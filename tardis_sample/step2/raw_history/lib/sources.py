"""串流核對獨立 raw、逐頻道歸檔及含歷史引用的固定入口。"""
from contextlib import closing
import hashlib
import json
from pathlib import Path

from common import LOG
from common.channel_archive import archive_db, merged_lines, read_catalog, source_members
from common.legacy_archive import References, verified
from common.protocol import ADAPTERS
from common.raw_reader import read_records
from common.segments import disk_names, first_seq, open_raw
from .inventory import describe, read, relative


def select(paths, family, verified_prefix=False):
    # 輸入可以是整批或單一交易所的目錄。固定連結實際所指的位置，避免交接途中改讀另一批。
    chosen = {}
    for path in paths:
        root = path if (path/'manifest.json').is_file() else path/family
        src = describe(root, dict(path=relative(root)))
        if src.info['exchange'] != family:
            raise ValueError(f'{path}: not {family}')
        if src.info['layout'] == 'worker':
            raise ValueError(f'{path}: worker cohort, use the archive with run_id={src.manifest["archive_id"]}')
        if src.info.get('prefix_only') and not verified_prefix:
            raise ValueError(f'{path}: unfinished archive, inspect scan and use --verified-prefix for confirmed data only')
        if src.root in chosen:
            raise ValueError(f'{path}: duplicate input path')
        chosen[src.root] = src
    # 只有實體位置、身分和已驗證範圍都相符時，才把明確指定的前批視為已包含。
    inherited = set()
    for src in chosen.values():
        prior = src.info.get('predecessor')
        if prior and (old := chosen.get(Path(prior['path']).resolve())):
            if old.run != prior['run_id'] or old.high > prior['included_through']:
                raise ValueError(f'{old.root.name}: unproven predecessor overlap, cannot safely count both archives')
            inherited.add(old.root)
            src.info['already_included'] = old.info['path']
            LOG.info('event=history_already_included run=%s through_seq=%d', old.run, old.high)
    selected = [s for s in chosen.values() if s.root not in inherited]
    if not selected or len({s.run for s in selected}) != len(selected):
        raise ValueError('duplicate or ambiguous input run_id')
    return selected


def plain(src):
    # 早期按頻道分檔的原文沿用共用 seq 歸併。主管版按檔名首序號讀，不碰運行資料庫。
    if src.manifest.get('schema_version') != 3:
        yield from read_records(src.root)
        return
    names = [n for n in disk_names(src.root, '*.jsonl*') if n.endswith(('.jsonl', '.jsonl.gz'))]
    for name in sorted(names, key=first_seq):
        with open_raw(src.root/'raw'/name, None) as handle:
            for line in handle:
                if not line.endswith(b'\n'):
                    raise ValueError(f'truncated raw line: {name}')
                yield json.loads(line)


def archived(src, first=1, *, single=False):
    # 一次只取一份封段收據，解壓時不持有在線 catalog 的 SQLite 讀交易。
    prior = src.manifest.get('predecessor')
    with closing(References(src.root, prior)) as refs:
        while first <= src.high:
            with read_catalog(archive_db(src.root), src.run) as db:
                part = db.execute('SELECT name,last,digest FROM sources WHERE first=? AND last<=? AND cleaned=1',
                                  (first, src.high)).fetchone()
                if not part or part[1] < first:
                    raise ValueError(f'missing receipt at {src.run}/{first}')
                name, last, digest = part
                members = source_members(db, name)
            if prior and last <= prior['prefix']:
                with verified(src.root, prior, name, (first, last, digest)) as handle:
                    for line in handle:
                        row = json.loads(line)
                        row.setdefault('source_run_id', prior['run_id'])
                        yield row
            else:
                yield from member_records(src, refs, members, first, last, digest)
            if single:
                break
            first = last + 1


def member_records(src, refs, members, first, last, digest):
    # 分卷摘要和原始封段摘要都要相符。舊文引用及文字差異還原後，新檔不再依賴外部路徑。
    sha = hashlib.sha256()
    expected = first
    with closing(merged_lines(src.root/'archive', members, check_compressed=True)) as lines:
        for line in lines:
            sha.update(line)
            row = json.loads(line)
            if 'archive_ref' in row:
                if not refs.info:
                    raise ValueError('archive_ref without predecessor')
                if src.info.get('keep_provenance') and row.get('source_run_id') == refs.info['run_id'] and 'raw_patch' not in row:
                    row['_history_archive_origin'] = [src.info['predecessor']['path'], refs.info['run_id'], row['archive_ref'][-1]]
                row = refs.resolve(row)
                del row['archive_ref']
                row.pop('raw_patch', None)
            yield row
            expected += 1
    if expected != last + 1 or sha.hexdigest() != digest:
        raise ValueError(f'{src.run}: invalid source count/SHA-256 at {first}..{last}')


def records(src):
    # 逐筆核對完整序號、交易所、原文及時間。時鐘倒退只修正比較鍵，不改寫接收時間。
    info = src.info
    order = count = 0
    stream = plain(src) if info['layout'] == 'raw' else archived(src)
    with closing(stream):
        for count, row in enumerate(stream, 1):
            if type(row.get('seq')) is not int or row['seq'] != count or count > src.high:
                raise ValueError(f'{src.run}: expected seq {count}, got {row.get("seq")}')
            stamp = row['local_timestamp']
            if type(stamp) is not int or stamp <= 0:
                raise ValueError(f'{src.run}/{count}: invalid local_timestamp')
            if row['kind'] != 'event':
                if (ADAPTERS.get(row['exchange']) != info['exchange']
                        or not all(isinstance(row[k], str) and row[k] for k in ('symbol', 'channel'))):
                    raise ValueError(f'{src.run}/{count}: mismatched route')
                if row['kind'] not in ('rest','ws','message','data') or not isinstance(row.get('raw'), str):
                    raise ValueError(f'{src.run}/{count}: unsupported envelope')
                if 'archive_ref' in row or 'raw_patch' in row:
                    raise ValueError(f'{src.run}/{count}: unresolved predecessor reference')
            if stamp < order:
                info['clock_regressions'] = info.get('clock_regressions', 0) + 1
            order = max(order, stamp)
            info['first_us'] = min(stamp, info.get('first_us', stamp))
            info['last_us'] = order
            yield order, row
    if count != src.high:
        raise ValueError(f'{src.run}: read {count} records, expected {src.high}')
    if read(src.root/'manifest.json').get('run_id') != src.manifest.get('run_id'):
        raise ValueError(f'{src.run}: run identity changed')
