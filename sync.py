"""Incremental archive of public battle metadata. Python 3.12 + zstandard."""
import argparse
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
COMPRESS = zstandard.ZstdCompressor(level=9, write_checksum=True)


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
    return COMPRESS.compress(json.dumps(obj, ensure_ascii=False, separators=(',', ':'),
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


def sync(root, known, get=fetch, budget=2100):
    start = time.monotonic()
    state = root / 'sync-state.json'
    old = json.loads(state.read_bytes()) if state.exists() else {}
    head, headers = discover(old.get('head', 0), get)
    pending = set(old.get('pending', [])) | headers.keys()
    if not all(type(i) is int and i > 0 for i in pending):
        raise ValueError('Invalid queue')
    files = []
    for bid in sorted(pending):
        if time.monotonic() - start > budget:
            break
        path = f'battles/{bid//1000}/{bid}.json.zst'
        dest = root / path
        if path in known or dest.is_file():
            pending.remove(bid)
            continue
        try:
            header = headers.get(bid) or get(f'/{bid}')
            if header.get('isPublic') is False:
                pending.remove(bid)
                continue
            data = encode(bid, header, get(f'/{bid}/meta'))
        except (OSError, ValueError, KeyError, TypeError) as exc:
            print(f'::warning::Battle {bid}: {type(exc).__name__}; queued for retry')
            if isinstance(exc, HTTPError) and exc.code == 429:
                break
            continue
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_suffix('.tmp')
        tmp.write_bytes(data)
        tmp.replace(dest)
        files.append(path)
        pending.remove(bid)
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
