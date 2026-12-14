"""主機唯讀盤點。接收時間來自首尾兩個實際封段，報告不收錄行情原文或連線設定。"""
from collections import defaultdict
from contextlib import closing
from datetime import datetime, timezone
import gzip
import json
from pathlib import Path
import shutil

from common.channel_archive import archive_db, read_catalog
from common.segments import disk_names, first_seq, open_raw
from .inventory import read, relative
from .sources import archived


def worker_data(root):
    # 標示尚在 worker 的原檔和停收證據，不能把封段末端當成已發布的正式 seq。
    workers = {}
    for slot in ('A', 'B'):
        folder = root/'workers'/slot
        if not folder.is_dir():
            continue
        mark = read(folder/'sealed.json')
        row = {k: mark.get(k) for k in ('stopped', 'run_id', 'cohort_id', 'last', 'boundary', 'capture_end_us_exclusive')}
        ready = sorted(folder.glob('*.ready'))
        row.update(ready=len(ready), partial=sum(1 for _ in folder.glob('*.part')), raw_files=0, raw_bytes=0)
        for path in folder.glob('*.jsonl'):
            try:
                row['raw_bytes'] += path.stat().st_size
                row['raw_files'] += 1
            except FileNotFoundError:
                row['changed_during_scan'] = True
        if ready:
            row['first_ready'] = read(ready[0]).get('first')
            row['last_ready'] = read(ready[-1]).get('last')
        workers[slot] = row
    return workers


def physical(root, info):
    # 分別統計實體分卷與非正式 raw，未歸檔的尾段只列存量。
    try:
        workers = worker_data(root)
    except (OSError, ValueError) as exc:
        workers = {}
        info['worker_check_error'] = str(exc).replace(str(Path.cwd())+'/', '')
    info.update(workers=workers, ready=sum(w['ready'] for w in workers.values()), raw_files=0, partial=0, raw_bytes=0)
    for name in disk_names(root, '*.jsonl*'):
        if name.endswith('.part'):
            info['partial'] += 1
        elif name.endswith(('.jsonl', '.jsonl.gz')):
            try:
                info['raw_bytes'] += (root/'raw'/name).stat().st_size
                info['raw_files'] += 1
            except FileNotFoundError:
                info['changed_during_scan'] = True
    try:
        health = read(root/'_state/archive-health.json')
    except (OSError, ValueError) as exc:
        info['archive_health_error'] = str(exc).replace(str(Path.cwd())+'/', '')
        health = {}
    if health:
        fields = ('ok','updated','verified_through_seq','pending_segments','pending_inputs','blocked_by_frontier_us')
        info['archive_health'] = {k:health[k] for k in fields if k in health}
    if archive_db(root).is_file():
        info['catalog_bytes'] = archive_db(root).stat().st_size
    if not (root/'manifest.json').is_file():
        info['orphan_files'] = sum(1 for p in root.glob('*.jsonl*') if p.is_file())
        info['orphan_archive_files'] = sum(1 for p in (root/'archive').rglob('*.jsonl.gz') if p.is_file())


def inspect_files(root, db, info):
    # 只對照 catalog 已登記大小。逐檔壓縮和原文摘要另由 verify 或 build 完整核對。
    tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    latest, = db.execute('SELECT max(last) FROM sources').fetchone()
    if latest > info['through_seq']:
        # 即時批次可能另有已寫入、尚未發布的成員，核對範圍只到本次的收據。
        paths = db.execute('SELECT NULL,path,max(start+size) FROM members m JOIN sources s ON m.source=s.name '
                           'WHERE s.last<=? GROUP BY path', (info['through_seq'],))
    elif 'days' in tables:
        paths = db.execute("SELECT day,day||'.jsonl.gz',bytes FROM days")
    elif 'parts' in tables:
        paths = db.execute('SELECT day,path,bytes FROM parts')
    else:
        paths = db.execute('SELECT NULL,path,max(start+size) FROM members GROUP BY path')
    base = (root/'archive').resolve()
    dates = defaultdict(int)
    info.update(archive_files=0, archive_bytes=0)
    for day, name, size in paths:
        path = (base/name).resolve()
        if not path.is_relative_to(base):
            raise ValueError('invalid archive member path')
        try:
            actual = path.stat().st_size
        except FileNotFoundError:
            actual = -1
        if actual < size:
            info.setdefault('missing_or_short', []).append(name)
        info['archive_bytes'] += max(actual, 0)
        info['archive_files'] += 1
        dates[day or '?'] += size
    info['archive_days_bytes'] = dict(sorted(dates.items()))
    if info.get('missing_or_short'):
        raise ValueError(f'archive members missing or short: {len(info["missing_or_short"])}')


def plain_edge(path):
    # 原始 gzip 只展開指定首尾檔，採集端從未封尾的 .part 不可作為交接證據。
    with open_raw(path, None) as stream:
        for line in stream:
            if not line.endswith(b'\n'):
                raise ValueError(f'truncated line: {path.name}')
            yield json.loads(line)


def edge_segments(src):
    # 每個歸檔只查首尾兩段，使用已固定 seq 查原檔位置，不猜測 UTC 日檔順序。
    if src.info['layout'] == 'raw':
        names = [n for n in disk_names(src.root, '*.jsonl*') if n.endswith(('.jsonl', '.jsonl.gz'))]
        if src.manifest.get('raw_schema_version') == 1 or (src.info['schema'] == 2 and any(n.endswith('.jsonl') for n in names)):
            return
        names.sort(key=first_seq)
        for name in dict.fromkeys((names[0], names[-1])):
            yield plain_edge(src.root/'raw'/name)
    else:
        with read_catalog(archive_db(src.root), src.run) as db:
            last, = db.execute('SELECT first FROM sources WHERE last=?', (src.high,)).fetchone()
        for first in dict.fromkeys((1,last)):
            yield archived(src, first, single=True)


def edges(src):
    # 只呈報抽查到的來源時間，首段或末段未出現的稀疏頻道不推論缺失。
    samples = []
    for segment in edge_segments(src):
        feeds = {}
        first = last = None
        with closing(segment):
            for row in segment:
                seq, stamp = row['seq'], row['local_timestamp']
                if type(seq) is not int or type(stamp) is not int or stamp <= 0:
                    raise ValueError(f'{src.run}: invalid edge timestamp or sequence')
                if last is not None and seq != last[0]+1:
                    raise ValueError(f'{src.run}: non-contiguous edge at {seq}')
                last = [seq, stamp]
                first = first or last
                if row['kind'] == 'event':
                    continue
                name = '/'.join(row[k] for k in ('exchange','symbol','channel'))
                span = feeds.setdefault(name, [stamp,stamp,0])
                span[0], span[1], span[2] = min(span[0], stamp), max(span[1], stamp), span[2]+1
        if not first:
            raise ValueError(f'{src.run}: empty edge segment')
        samples.append(dict(first=first, last=last, feeds=feeds))
    if not samples:
        src.info['edge_note'] = 'interleaved legacy files require --verify'
        return
    if samples[0]['first'][0] != 1 or samples[-1]['last'][0] != src.high:
        raise ValueError(f'{src.run}: first or last edge sequence mismatch')
    src.info.update(edges=samples, head_us=samples[0]['first'][1], tail_us=samples[-1]['last'][1])


def joins(entries):
    # 已完整引用的前批從候選中排除，僅部分引用的不直接建議再次合併。
    by_family = defaultdict(list)
    parents = {s['predecessor']['path']:(s['predecessor'],s['path']) for s in entries
               if s.get('predecessor') and s['result'] != 'unavailable'}
    for row in entries:
        if row['result'] in ('unavailable', 'use_archive'):
            continue
        prior, parent = next((parents[p] for p in [row['path'],*row.get('aliases',[])] if p in parents), (None,None))
        if prior and row['run_id'] == prior['run_id']:
            row['included_through'] = prior['included_through']
            row['unconfirmed_tail_records'] = max(0, row['through_seq'] - prior['included_through'])
            row['read_from'] = parent
            row['action'] = '檢查未確認尾段' if row['unconfirmed_tail_records'] else '已包含'
            continue
        if row.get('head_us') or row.get('first_us'):
            by_family[row['exchange']].append(row)
    pairs = []
    for family, runs in by_family.items():
        runs.sort(key=lambda r:r.get('head_us') or r['first_us'])
        for left, right in zip(runs, runs[1:]):
            end = left.get('tail_us') or left['last_us']
            start = right.get('head_us') or right['first_us']
            previous = left['edges'][-1]['feeds'] if left.get('edges') else left.get('feeds', {})
            current = right['edges'][0]['feeds'] if right.get('edges') else right.get('feeds', {})
            distances = {k: current[k][0]-previous[k][1] if k in current and k in previous else None
                         for k in sorted(current.keys() | previous.keys())}
            pairs.append(dict(exchange=family, left=left['path'], right=right['path'], left_last_us=end,
                              right_first_us=start, distance_us=start-end, feed_distance_us=distances))
    return pairs


def summarize(base, entries):
    # 只包含相對目錄、身分、收據、日期和統計，方便在主機外審查。
    disk = shutil.disk_usage(base)
    archives = {(r['exchange'],r['run_id']):r['path'] for r in entries
                if r.get('layout') == 'continuous' and r['result'] != 'unavailable'}
    for row in entries:
        if row['result'] == 'unavailable':
            row['action'] = '需檢查'
        elif row.get('archive_id'):
            row['read_from'] = archives.get((row['exchange'],row['archive_id']))
            row['action'] = '讀正式歸檔' if row['read_from'] else '找不到對應歸檔'
        elif row.get('prefix_only'):
            row['action'] = '只可取已驗證前綴'
        elif row['layout'] == 'continuous':
            row['action'] = '已有正式入口'
        else:
            row['action'] = '可嘗試轉換'
    try:
        active = read(base/'.active-run.json').get('path')
    except (OSError, ValueError, AttributeError):
        active = None
    return dict(created_utc=datetime.now(timezone.utc).isoformat(), root=relative(base), free_bytes=disk.free,
                active=relative(base/active) if active else None, rotating=(base/'.rotation.json').is_file(),
                runs=entries, boundaries=joins(entries))


def save(report):
    # 單獨存放結果，不在採集樹建立檔案，同名檔不覆蓋。
    folder = Path(__file__).resolve().parents[1]/'output'
    folder.mkdir(exist_ok=True)
    path = folder/datetime.now(timezone.utc).strftime('inventory-%Y%m%dT%H%M%S-%fZ.json.gz')
    with gzip.open(path, 'xt', encoding='utf8') as handle:
        json.dump(report, handle, ensure_ascii=False, indent=2)
    return relative(path)
