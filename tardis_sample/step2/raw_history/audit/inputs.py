"""由一次 server 盤點固定讀取範圍。只讀歷史原檔、歸檔收據和已停收席位的封段。"""
from contextlib import closing
from importlib import import_module
from pathlib import Path

from common.channel_archive import archive_db, read_catalog
from common.segments import disk_names, first_seq
from ..lib.inventory import READ_ERRORS, family_of, read, relative
from ..lib.report import plain_edge
from ..lib.sources import archived, select

input_rows = import_module('01_collector.storage.segments.worker').input_rows


def targets(report, families):
    # 以歸檔身分排除已完整繼承的舊批。部分繼承必須保留舊側和新側，不能只看 preserved。
    parents = {r['path']: r for r in report['runs'] if r.get('through_seq')}
    for item in report['runs']:
        if item.get('exchange') not in families:
            continue
        if item.get('layout') == 'worker':
            for slot, worker in item['workers'].items():
                if worker.get('stopped') and worker['ready']:
                    yield item, slot
        elif item.get('through_seq'):
            parent = parents.get(item.get('read_from'), {})
            prior = parent.get('predecessor', {})
            if prior.get('run_id') == item['run_id'] and prior.get('included_through', 0) >= item['through_seq']:
                continue
            yield item, None
        elif item.get('raw_files') and item.get('error') == 'unfinalized raw files or unknown count':
            yield item, None


def identity(root, item):
    # 盤點中的路徑只可指向既定資料根之內，防止換連結後讀到另一批。
    path = Path(item['path']).resolve(strict=True)
    if not path.is_relative_to(root.resolve(strict=True)):
        raise ValueError('source outside raw root')
    manifest = read(path/'manifest.json')
    if (manifest.get('run_id') != item['run_id'] or family_of(manifest) != item['exchange']
            or manifest.get('cohort_id',item['run_id'])!=item.get('cohort_id',item['run_id'])):
        raise ValueError('manifest identity changed since inventory')
    return path, manifest


def health_reports(report, families):
    # 舊歸檔即使已被完整引用，其歷史告警仍要獨立查閱。報告更新時間可能晚於固定收據。
    for item in report['runs']:
        if (item.get('exchange') not in families or not item.get('through_seq') or
                item.get('layout') not in ('channel','daily','continuous')):
            continue
        result = dict(path=item['path'], run_id=item['run_id'], inventory_seq=item['through_seq'])
        try:
            path, _ = identity(Path(report['root']), item)
            state = read(path/'_state/archive-health.json')
            result.update(updated=state.get('updated'), reported_seq=state.get('verified_through_seq'),
                          merged_sequence_gaps=state.get('merged_sequence_gaps'))
            proof = read(path/'_state/reclaim.json')
            if (proof.get('run_id') == item['run_id'] and proof.get('status') == 'complete'
                    and proof.get('cohort_id',item['run_id'])==item.get('cohort_id',item['run_id'])):
                result['incident_rows_all_workers'] = proof.get('incidents', {}).get('counts', {}).get('gaps')
        except READ_ERRORS as exc:
            result['error'] = str(exc).replace(str(Path.cwd())+'/', '')
        yield result


def worker_parts(path, item, slot):
    # 第一份保留段之前可以已交付。只在目前保留範圍內檢查 delivery_sequence。
    folder = path/'workers'/slot
    saved = item['workers'][slot]
    mark = read(folder/'sealed.json')
    if (mark.get('cohort_id',mark.get('run_id'))!=item.get('cohort_id',item['run_id'])
            or mark.get('worker') != slot or mark.get('run_id') != item['run_id'] or
            mark.get('stopped') is not True or mark.get('last') != saved['last']):
        raise ValueError('worker is active or final identity changed')
    files = sorted(folder.glob('*.ready'))
    if len(files) != saved['ready'] or not files:
        raise ValueError('retained worker segments changed since inventory')
    if {p.stem for p in files} != {p.stem for p in folder.glob('*.jsonl')}:
        raise ValueError('unpaired worker .ready or .jsonl')
    parts = [(int(p.stem), p) for p in files]
    return parts, saved['first_ready'], saved['last'], None


def shared_prefix(item):
    # 只有另有獨立輸入而尚未全部承接的前批，才從共用前綴之後讀取。
    old = item.get('predecessor', {})
    return old['prefix'] if old and old['included_through'] < old['available'] else 0


def archive_parts(path, item):
    # 在線歸檔縱使繼續追加，亦只抽查盤點當下已確認的範圍。
    src, = select([path], item['exchange'], verified_prefix=True)
    if src.run != item['run_id'] or src.high < item['through_seq']:
        raise ValueError('archive identity or verified range changed')
    src.info['through_seq'] = item['through_seq']
    old = item.get('predecessor', {})
    current = src.info.get('predecessor', {})
    if any(old.get(k) != current.get(k) for k in ('run_id', 'prefix')):
        raise ValueError('predecessor identity or prefix changed')
    skip = shared_prefix(item)
    with read_catalog(archive_db(path), src.run) as db:
        parts = db.execute('SELECT first,last FROM sources WHERE first>? AND last<=? AND cleaned=1 ORDER BY first',
                           (skip, src.high)).fetchall()
    return parts, skip+1, src.high, src


def prepare(root, item, slot):
    # raw 的 .part 只列數量，絕不升格為可回放的正式分段。
    path, manifest = identity(root, item)
    if slot:
        if manifest.get('archive_id') != item['archive_id']:
            raise ValueError('worker archive identity changed')
        return worker_parts(path, item, slot)
    if item.get('layout') in ('channel', 'daily', 'continuous'):
        return archive_parts(path, item)
    if item['schema'] != 3 or manifest.get('schema_version') != 3:
        raise ValueError('interleaved raw requires a different sequence reader')
    files = list(disk_names(path, '*.jsonl*'))
    names = [n for n in files if n.endswith(('.jsonl', '.jsonl.gz'))]
    if len(names) != item['raw_files'] or sum(n.endswith('.part') for n in files) != item['partial']:
        raise ValueError('raw file count changed since inventory')
    return sorted((first_seq(n), path/'raw'/n) for n in names), 1, item['declared_records'], None


def rows(part, src, slot, item):
    # 一次只開一段。讀到末端才有 SHA、gzip 和筆數證據，不能提早退出。
    first, ref = part
    if src:
        stream, last = archived(src, first, single=True), ref
    elif slot:
        info = read(ref)
        if (info.get('cohort_id',item['run_id'])!=item.get('cohort_id',item['run_id'])
                or info['worker'] != slot or info['first'] != first):
            raise ValueError('worker receipt mismatch')
        stream, last = input_rows(ref.with_suffix('.jsonl'), info), info['last']
    else:
        stat = ref.stat()
        stream, last = plain_edge(ref), None
    key = 'delivery_sequence' if slot else 'seq'
    expected = first
    with closing(stream):
        for row in stream:
            if type(row.get(key)) is not int or row[key] != expected:
                raise ValueError(f'expected {key} {expected}, got {row.get(key)}')
            expected += 1
            yield row
    if expected == first or last is not None and expected != last+1:
        raise ValueError('empty segment or end sequence mismatch')
    if not src and not slot:
        now = ref.stat()
        if (stat.st_ino, stat.st_size, stat.st_mtime_ns) != (now.st_ino, now.st_size, now.st_mtime_ns):
            raise ValueError(f'{relative(ref)} changed while reading')


def sections(parts, limit):
    # 分開取樣時不會將未讀的中間段當成時間缺口或序號跳號。
    if not limit or len(parts) <= 2*limit:
        yield 'all', parts
    else:
        yield 'head', parts[:limit]
        yield 'tail', parts[-limit:]
