import json
import threading
from unittest.mock import patch
import tempfile
import unittest
from pathlib import Path
import sync


class TestSync(unittest.TestCase):
    def test_incremental(self):
        def header(i):
            return dict(id=i, date='2026-12-27T13:00:00Z', isPublic=i != 4)

        calls = []

        def get(path):
            if path.startswith('/search'):
                return dict(items=[header(i) for i in [1, 2, 3, 4, 3]], totalPages=1)
            calls.append(path)
            if path == '/2/meta':
                raise OSError()
            return dict(id=3, summary=dict(Participants=[dict(Id='3', Name='003')]),
                        details=dict(FightStatistic=dict(Data={'3': {}}), UnitInfos=[], UnitDeaths=[]))

        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            known = {'battles/0/1.json.zst'}
            sync.sync(root, known, get)
            data = (root / 'battles/0/3.json.zst').read_bytes()
            obj = json.loads(sync.zstandard.ZstdDecompressor().decompress(data))
            self.assertEqual(obj['Summary']['Participants'], [dict(Id=3, Name='003')])
            self.assertEqual(json.loads((root / 'sync-state.json').read_bytes())['pending'], [2])
            sync.sync(root, known, get)
            self.assertCountEqual(calls, ['/2/meta', '/3/meta', '/2/meta'])

    def test_parallel_progress_and_throttle(self):
        barrier = threading.Barrier(2, timeout=5)
        reported = threading.Event()

        def log(message, **kwargs):
            if 'Processed' in message and 'failed 1' in message:
                reported.set()

        def get(path):
            if path.startswith('/search'):
                return dict(items=[dict(id=i, date='2026-12-27T13:00:00Z', isPublic=True)
                                   for i in range(1, 5)], totalPages=1)
            barrier.wait()
            if path == '/1/meta':
                raise sync.HTTPError(path, 429, 'rate limit', {}, None)
            self.assertEqual(path, '/2/meta')
            self.assertTrue(reported.wait(5))
            return dict(id=2, summary=dict(Participants=[dict(Id=2)]),
                        details=dict(FightStatistic=dict(Data={'2': {}}), UnitInfos=[], UnitDeaths=[]))

        with tempfile.TemporaryDirectory() as d, patch.object(sync, 'WORKERS', 2), \
                patch.object(sync, 'print', log, create=True):
            root = Path(d)
            files = sync.sync(root, set(), get, interval=0.05)
            self.assertEqual(files, ['battles/0/2.json.zst', 'sync-state.json'])
            self.assertEqual(json.loads((root / 'sync-state.json').read_bytes())['pending'], [1, 3, 4])

    def test_failed_search_keeps_checkpoint(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            path = root / 'sync-state.json'
            path.write_text('{"head":1234}')
            with self.assertRaises(ValueError):
                sync.sync(root, set(), lambda _: {'items': []})
            self.assertEqual(json.loads(path.read_bytes()), {'head': 1234})

    def test_overlap(self):
        pages = []
        def get(path):
            pages.append(path)
            page = len(pages)
            h = dict(id=page, isPublic=True, date=f'2026-12-27T{14-page}:00:00Z')
            return dict(items=[h], totalPages=5)
        stamp = int(sync.datetime.fromisoformat('2026-12-27T13:00:00Z').timestamp())
        self.assertEqual(list(sync.discover(stamp, get)[1]), [1, 2, 3])
