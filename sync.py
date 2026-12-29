"""Incremental archive of public battle metadata. Python 3.12 + zstandard."""
import argparse
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import threading
import json
import time
import urllib.request
from datetime import datetime
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.error import HTTPError

import zstandard

API = 'https://api.brokenarrowgame.store/replay'
OVERLAP = 80 * 60
WORKERS = 16
LOCAL = threading.local()


def fetch(path):
    for attempt in range(4):
        body = b'{}' if path.startswith('/search?') else None
        req = urllib.request.Request(API + path, body, {
            'User-Agent': 'BrokenArrowPublicDataset/1.0', 'Content-Type': 'application/json'})
        delay = 2 ** (attempt + 1)
        try:
            with urllib.request.urlopen(req, timeout=30) as response:
                return json.load(response)
        except HTTPError as exc:
            if exc.code not in (408, 429, 500, 502, 503, 504) or attempt == 3:
                raise
            retry = exc.headers.get('Retry-After')
            if retry:
                try:
                    delay = max(delay, int(retry))
                except ValueError:
                    delay = max(delay, parsedate_to_datetime(retry).timestamp() - time.time())
        except (OSError, ValueError):
            if attempt == 3:
                raise
        time.sleep(delay)


def numeric(v):
    if isinstance(v, dict):
        return {k: x if k in ('Name', 'Specs') else numeric(x) for k, x in v.items()}
    if isinstance(v, list):
        return [numeric(x) for x in v]
    if isinstance(v, str) and v.isascii() and v.removeprefix('-').isdigit():
        return int(v)
    return v


def encode(bid, header, meta):
    if header.get('isPublic') is not True or header['id'] != bid or meta['id'] != bid:
        raise ValueError('Non-public battle or ID mismatch')
    obj = {k[0].upper() + k[1:]: v for k, v in header.items() if k != 'summary'}
    obj['Summary'] = numeric(meta['summary'])
    d = obj['Details'] = numeric(meta['details'])
    stat = d['FightStatistic']
    players = stat['Data']
    if not obj['Summary']['Participants'] or not isinstance(players, dict) or not players:
        raise ValueError('Missing participants')
    for p in players.values():
        for field in ('UnitData', 'TransferredUnits'):
            if p.get(field) is None:
                p[field] = {}
    if (d.get('Units') is None and d.get('UnitDeaths') == [] and d.get('UnitInfos') == []
            and all(not any(p.get(k) for k in ('UnitData', 'TransferredUnits', 'Destruction',
                                               'Losses', 'TotalSpawnedUnitScore')) for p in players.values())):
        d['Units'] = {}
    for field, kind in [('Units', dict), ('UnitInfos', list), ('UnitDeaths', list)]:
        if not isinstance(d.get(field), kind):
            raise ValueError('Missing ' + field)
    for k in ('WinnerTeam', 'MapId', 'VictoryLevel', 'EndMatchReason', 'LobbyType'):
        if obj.get(k) is None:
            obj[k] = stat.get('Type' if k == 'LobbyType' else k)
    if not hasattr(LOCAL, 'compressor'):
        LOCAL.compressor = zstandard.ZstdCompressor(level=9, write_checksum=True)
    return LOCAL.compressor.compress(json.dumps(obj, ensure_ascii=False, separators=(',', ':'),
                                        allow_nan=False).encode())


def discover(previous, get):
    page, head, found = 1, previous, {}
    while True:
        result = get(f'/search?page={page}&pageSize=15')
        if not result['items'] or result.get('page', page) != page:
            raise ValueError('Unexpected search page')
        stamps = []
        for b in result['items']:
            stamp = int(datetime.fromisoformat(b['date']).timestamp())
            stamps.append(stamp)
            if b.get('isPublic') is True:
                bid = b['id']
                if type(bid) is not int or bid <= 0:
                    raise ValueError('Invalid battle ID')
                head = max(head, stamp)
                found[bid] = b
        # First run: approximately two hours. Later: catch up to the previous head.
        cutoff = previous - OVERLAP if previous else head - 7200
        if page >= result['totalPages'] or (head and max(stamps) < cutoff):
            break
        page += 1
    if not found:
        raise ValueError('No public records')
    return head, found


def sync(root, known, get=fetch, budget=2100, interval=30):
    start = time.monotonic()
    stop = threading.Event()
    status = 'Searching for public battles'

    def report():
        while not stop.wait(interval):
            print(f'[{time.monotonic()-start:.0f}s] {status}', flush=True)

    def update(message):
        nonlocal status
        status = message

    print(status, flush=True)
    reporter = threading.Thread(target=report, daemon=True)
    reporter.start()
    try:
        return collect(root, known, get, start + budget, update)
    finally:
        stop.set()
        reporter.join()


def collect(root, known, get, deadline, update):
    state = root / 'sync-state.json'
    old = json.loads(state.read_bytes()) if state.exists() else {}

    def search(path):
        update(f'Searching public battles: {path}')
        return get(path)

    head, headers = discover(old.get('head', 0), search)
    pending = set(old.get('pending', [])) | headers.keys()
    if not all(type(i) is int and i > 0 for i in pending):
        raise ValueError('Invalid queue')
    files = []
    queue = []
    for bid in sorted(pending):
        path = f'battles/{bid//1000}/{bid}.json.zst'
        dest = root / path
        if path in known or dest.is_file():
            pending.remove(bid)
        else:
            queue.append((bid, path))

    def download(bid):
        header = headers.get(bid) or get(f'/{bid}')
        if header.get('isPublic') is False:
            return None
        return encode(bid, header, get(f'/{bid}/meta'))

    total = len(queue)
    print(f'Download queue: {total}; up to {WORKERS} workers', flush=True)
    active = {}
    sent = failed = streak = 0
    limit = WORKERS
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        while True:
            while sent < total and len(active) < limit and time.monotonic() < deadline:
                bid, path = queue[sent]
                active[pool.submit(download, bid)] = (bid, path)
                sent += 1
            done = sent - len(active)
            update(f'Processed {done}/{total} ({done/max(total,1):.1%}); saved {len(files)}; '
                   f'active {len(active)}; failed {failed}; remaining {len(pending)}')
            if not active:
                break
            for future in wait(active, return_when=FIRST_COMPLETED).done:
                bid, path = active.pop(future)
                try:
                    data = future.result()
                except (OSError, ValueError, KeyError, TypeError) as exc:
                    failed += 1
                    reason = f'HTTP {exc.code}' if isinstance(exc, HTTPError) else type(exc).__name__
                    print(f'::warning::Battle {bid}: {reason}; queued for retry', flush=True)
                    if isinstance(exc, HTTPError) and exc.code == 429:
                        limit = 0  # Drain in-flight requests; preserve the rest for next sync.
                    elif limit and isinstance(exc, OSError):
                        limit = max(1, limit // 2)
                    streak = 0
                    continue
                if data is not None:
                    dest = root / path
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    tmp = dest.with_suffix('.tmp')
                    tmp.write_bytes(data)
                    tmp.replace(dest)
                    files.append(path)
                pending.remove(bid)
                streak += 1
                if streak >= 32 and 0 < limit < WORKERS:
                    limit += 1
                    streak = 0
    state.with_suffix('.tmp').write_text(json.dumps({'head': head, 'pending': sorted(pending)}) + '\n',
                                         encoding='utf8')
    state.with_suffix('.tmp').replace(state)
    print(f'New battles: {len(files)}; pending: {len(pending)}')
    return files + [state.name]


if __name__ == '__main__':
    cli = argparse.ArgumentParser()
    cli.add_argument('--known', type=Path)
    cli.add_argument('--manifest', type=Path)
    cli.add_argument('--out', type=Path, default=Path.cwd())
    args = cli.parse_args()
    args.out.mkdir(exist_ok=True, parents=True)
    known = set(args.known.read_text().splitlines()) if args.known else set()
    paths = sync(args.out, known)
    if args.manifest:
        args.manifest.write_text('\n'.join(paths) + '\n', encoding='utf8')
