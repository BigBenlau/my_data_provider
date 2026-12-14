"""盤點原文位置及版本，固定本次轉檔可見的收據，絕不取採集鎖。"""
from importlib import import_module
from dataclasses import dataclass
import os
from pathlib import Path
import sqlite3
import zlib

from common import LOG, utc
from common.channel_archive import archive_db, read_catalog
from common.legacy_archive import predecessor
from common.protocol import ADAPTERS, FAMILIES

read = import_module('01_collector.runtime.state').read
READ_ERRORS = (OSError, EOFError, ValueError, KeyError, TypeError, OverflowError, AttributeError,
               IndexError, sqlite3.Error, zlib.error)


def relative(path):
    # 報告不保存特定主機絕對路徑。
    return os.path.relpath(path)


def family_of(manifest):
    # 舊的單市場和報價群組都須唯一對應同一家交易所。
    cfg = manifest.get('config', {})
    markets = cfg.get('markets') or list(cfg.get('market_settings', {}))
    families = {ADAPTERS[m] for m in [*markets, manifest.get('exchange')] if m}
    if cfg.get('family'):
        families.add(cfg['family'])
    if len(families) != 1 or not families <= FAMILIES.keys():
        raise ValueError(f'ambiguous exchange family: {sorted(families)}')
    return families.pop()


@dataclass
class Source:
    root: Path
    manifest: dict
    info: dict

    @property
    def run(self):
        # 舊單程序格式可能沒有 run_id，使用清單中的相對位置區別來源。
        return self.manifest.get('run_id') or self.info['path']

    @property
    def high(self):
        # 截止點於開始讀取前固定，同一輪不得跟著寫入者移動。
        return self.info['through_seq']


def inspect_catalog(source):
    # 同一讀交易內核對歸檔身分、完整的封段範圍和已發布的最後收據。
    from .report import inspect_files
    root, m, info = source.root, source.manifest, source.info
    with read_catalog(archive_db(root), m['run_id']) as db:
        if m.get('continuous'):
            proof = db.execute('SELECT seq,through_us FROM verified ORDER BY seq DESC LIMIT 1').fetchone()
            if not proof:
                raise ValueError('no published verification watermark')
            high, info['through_us'] = proof
        else:
            high, = db.execute('SELECT coalesce(max(last),0) FROM sources WHERE cleaned=1').fetchone()
            if m['status'] not in ('stopped', 'complete'):
                info['prefix_only'] = True
        if m['status'] in ('stopped', 'complete') and high != m['raw_records']:
            raise ValueError(f'catalog ends at {high}, expected {m["raw_records"]}')
        end = 0
        for first, last, cleaned in db.execute('SELECT first,last,cleaned FROM sources WHERE last<=? ORDER BY first', (high,)):
            if first != end + 1 or last < first or cleaned != 1:
                raise ValueError(f'missing or unconfirmed receipt after {end}')
            end = last
        if not high or end != high:
            raise ValueError(f'no complete receipt through {high}')
        info.update(through_seq=high, layout='continuous' if m.get('continuous') else
                    'daily' if m.get('archive_layout_version') == 2 else 'channel')
        inspect_files(root, db, info)
    if m.get('predecessor'):
        prior = m['predecessor']
        parent, _ = predecessor(root, prior)
        if prior['family'] != info['exchange'] or prior['prefix'] > high:
            raise ValueError('predecessor outside verified range or different exchange')
        proof = read(root/'_state/predecessor-complete.json')
        inherited = prior['prefix']
        if proof and proof['run_id'] == prior['run_id'] and proof['seq'] <= high:
            inherited = max(inherited, proof['last'])
        with read_catalog(archive_db(parent), prior['run_id']) as old:
            prior_high, = old.execute('SELECT coalesce(max(last),0) FROM sources WHERE cleaned=1').fetchone()
        if inherited > prior_high:
            raise ValueError('predecessor receipt exceeds available archive')
        info['predecessor'] = dict(path=relative(parent), run_id=prior['run_id'], included_through=inherited,
                                   prefix=prior['prefix'], available=prior_high)


def describe(root, info):
    # 先記錄實體存量，讓缺檔、只剩衍生 CSV 或 worker 的目錄也出現在清單。
    from .report import physical
    root = root.resolve(strict=True)
    physical(root, info)
    m = read(root/'manifest.json')
    if not m:
        raise ValueError('missing manifest.json')
    cfg = m.get('config', {})
    info.update(run_id=m.get('run_id'),cohort_id=m.get('cohort_id',m.get('run_id')), status=m['status'], schema=m.get('schema_version', m.get('raw_schema_version')),
                started_us=m.get('started_us'), ended_us=m.get('ended_us'), declared_records=m.get('raw_records'),
                markets=cfg.get('markets'), symbols=cfg.get('symbols'), dedup_rule=m.get('dedup_rule_version'))
    info['exchange'] = family_of(m)
    info['market_settings'] = {k:{n: v.get(n, []) for n in ('symbols', 'channels')}
                               for k,v in cfg.get('market_settings', {}).items()}
    if info['schema'] not in (2, 3) and m.get('raw_schema_version') != 1:
        raise ValueError('unsupported raw schema')
    source = Source(root, m, info)
    if m.get('archive_id'):
        info.update(layout='worker', archive_id=m['archive_id'])
    elif archive_db(root).is_file() or m.get('continuous') or m.get('archive_layout_version'):
        inspect_catalog(source)
    elif not info['raw_files']:
        raise ValueError('no raw JSONL or archived catalog')
    elif info['partial'] or m['status'] not in ('stopped', 'complete') or not m.get('raw_records'):
        raise ValueError('unfinalized raw files or unknown count')
    else:
        info.update(layout='raw', through_seq=m['raw_records'])
    return source


def directories(base, errors):
    # 僅巡覽批次、交易所及 inputs。略過可能有數百萬份檔案的歸檔和工作區。
    if not base.is_dir():
        raise FileNotFoundError(relative(base))
    for path, folders, files in os.walk(base, onerror=errors.append):
        root = Path(path)
        # history 是本工具發布的成品。只排除有工具身分的目錄，既有同名原始備份仍須盤點。
        folders[:] = [name for name in folders if not (name == 'history' and
                      ((root/name/'.raw-history-v1').is_file() or (root/name/'view.json').is_file()))]
        if ('manifest.json' in files or {'raw', 'archive', 'workers'} & set(folders)
                or any(name.endswith(('.jsonl', '.jsonl.gz', '.jsonl.part', '.jsonl.gz.part')) for name in files)):
            yield root
        for name in sorted(folders):
            link = root/name
            if link.is_symlink() and (link/'manifest.json').is_file():
                yield link
        folders[:] = sorted(n for n in folders if n not in {'raw', 'workers', 'archive', '_spool', '_state', 'channels'}
                            and not (root/n).is_symlink())
        for name in files:
            if (root/name).is_symlink() and not (root/name).exists():
                yield root/name


def scan(base, verify=False, sample=False):
    # 對別名僅列一次實體資料，單個壞 run 不影響後續交易所的盤點。
    from .combine import observe
    from .report import edges
    from .sources import records
    entries, errors = {}, []
    for root in directories(base, errors):
        real = root.resolve()
        if real in entries:
            entries[real].setdefault('aliases', []).append(relative(root))
            continue
        info = entries[real] = dict(path=relative(root))
        try:
            source = describe(root, info)
            if info['layout'] == 'worker':
                info['result'] = 'use_archive'
            else:
                if sample:
                    edges(source)
                if verify:
                    for _, row in records(source):
                        if row['kind'] != 'event':
                            observe(source, row)
                info['result'] = 'verified' if verify else 'edges' if info.get('edges') else 'metadata'
        except READ_ERRORS as exc:
            info.update(result='unavailable', error=str(exc).replace(str(Path.cwd())+os.sep, ''))
            LOG.warning('event=history_unavailable path=%s error=%s', info['path'], info['error'])
    for exc in errors:
        path = Path(exc.filename)
        entries[path] = dict(path=relative(path), result='unavailable', error=exc.strerror)
    return sorted(entries.values(), key=lambda r: (r['started_us'] if type(r.get('started_us')) is int else 0, r['path']))


def day(stamp):
    # 損壞清單中的時間不得干擾其餘目錄的報告。
    try:
        return utc(stamp) if stamp else '?'
    except (TypeError, ValueError, OSError, OverflowError):
        return '?'


def display(info):
    # 快速清單用 UTC 顯示清單日期，與深度核驗得到的實際收訊日期分開。
    low = info.get('first_us') or info.get('head_us') or info.get('started_us')
    high = info.get('last_us') or info.get('tail_us') or info.get('through_us') or info.get('ended_us')
    print(info['path'], info.get('exchange', '?'), info.get('layout', '?'), info.get('action',''), info['result'],
          f"{day(low)}..{day(high)}", 'seq', info.get('through_seq', '-'),
          'ready', info.get('ready', '-'), 'partial', info.get('partial', '-'), 'run_id', info.get('run_id') or '-')
    for name in ('archive_id','read_from','aliases','predecessor','prefix_only','unconfirmed_tail_records','edge_note','error'):
        if info.get(name):
            print(' ', name, info[name])
