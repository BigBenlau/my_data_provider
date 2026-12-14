"""串流重播三版原始紀錄，驗證序號、提交範圍及採集鎖。"""
import fcntl
import gzip
import json
from .segments import catalog_entries, disk_names, first_seq, open_sealed, sealed_names, segment_batches, sealed_snapshot, legacy_capture_bounds
from pathlib import Path


def open_segment(path):
    # 壓縮只改儲存方式，不改 JSON 行、提交序號與原生時間。
    return gzip.open(path, 'rt', encoding='utf8') if path.suffix == '.gz' else path.open(encoding='utf8')


def read_records(run,recover=False,warnings=None):
    # 串流讀取 raw；驗證 seq，舊檔按 seq 合併，.part 僅在明確 recover 時讀完整行。
    warnings=warnings if warnings is not None else []
    manifest = Path(run) / 'manifest.json'
    if manifest.exists() and json.loads(manifest.read_text()).get('schema_version') == 3:
        yield from read_merged_records(run, recover, warnings)
        return
    expected=1
    files = [Path(run)/'raw'/n for n in sorted(disk_names(run, '*.jsonl.gz*'), key=first_seq)]
    legacy = [Path(run)/'raw'/name for name in disk_names(run, '*.jsonl')]
    if legacy:
        if files: raise ValueError('mixed legacy and v2 segments')
        from contextlib import ExitStack
        import heapq
        with ExitStack() as stack:
            def lines(handle):
                # 讀取單個舊版檔案並檢查其內部序號嚴格遞增。
                previous=0
                for line in handle:
                    r=json.loads(line)
                    if r['seq']<=previous: raise ValueError('non-increasing legacy segment sequence')
                    previous=r['seq']; yield dict(r,legacy_schema=True)
            streams=[lines(stack.enter_context(p.open(encoding='utf8'))) for p in legacy]
            for r in heapq.merge(*streams,key=lambda r:r['seq']):
                if r['seq']!=expected: raise ValueError('legacy raw sequence gap/duplicate')
                expected+=1; yield r
        return
    for path in files:
        partial=path.name.endswith('.part')
        if partial and not recover:raise ValueError(f'unclean segment {path}; use --recover')
        try:
            with gzip.open(path,'rt',encoding='utf8') as f:
                for line in f:
                    if not line.endswith('\n'):
                        if partial and recover:
                            warnings.append({'path':str(path),'reason':'incomplete last line'});break
                        raise ValueError('incomplete JSON line')
                    r=json.loads(line)
                    if r['seq']!=expected:
                        if not recover:raise ValueError(f'sequence mismatch: {expected} vs {r["seq"]}')
                        if r['seq']<expected:raise ValueError('duplicate/reversed sequence')
                        warnings.append({'path':str(path),'reason':'sequence gap','expected':expected,'actual':r['seq']})
                    expected=r['seq']+1;yield r
        except (EOFError,OSError) as e:
            if not (partial and recover):raise
            warnings.append({'path':str(path),'reason':str(e)})




def read_merged_records(run, recover=False, warnings=None):
    # 第三版以提交偏移識別有效尾端；不把未提交的完整 JSON 行誤當正式資料。
    expected = 1; root = Path(run); committed = None
    manifest = json.loads((root/'manifest.json').read_bytes())
    if manifest.get('continuous'):
        yield from continuous_records(root,manifest)
        return
    if recover and (root / '_state' / 'merge.sqlite').exists():
        import sqlite3
        db = sqlite3.connect(f'file:{root / "_state" / "merge.sqlite"}?mode=ro', uri=True)
        committed = db.execute('SELECT written FROM output').fetchone()[0]; db.close()
    names = {name.removesuffix('.gz') for name in disk_names(root, '*.jsonl*')
             if name.endswith(('.jsonl', '.jsonl.gz', '.jsonl.part'))}
    for name in sorted(names | sealed_names(root), key=lambda item: Path(item).name):
        path = root / 'raw' / name
        partial = path.name.endswith('.part')
        if partial and not recover: raise ValueError('unclean merged segment; restart supervisor or use --recover')
        with (open_segment(path) if partial else open_sealed(root, name)) as handle:
            for line in handle:
                if isinstance(line, bytes): line = line.decode('utf8')
                if partial and committed is not None and expected > committed: break
                if not line.endswith('\n'): raise ValueError('incomplete committed JSONL')
                record = json.loads(line)
                if record['seq'] != expected: raise ValueError('merged raw sequence gap/duplicate')
                expected += 1; yield record


def continuous_snapshot(root, manifest, day, through_us, *, as_of=None, as_of_seq=None):
    # 唯讀固定入口只認已發布的時間與序號，不從仍在寫入的工作庫推估重播範圍。
    from .channel_archive import archive_db, read_catalog
    from datetime import datetime, timezone
    from .source_coverage import DAY_US, MARGIN_US
    if day and through_us is None:
        through_us = int(datetime.fromisoformat(day).replace(tzinfo=timezone.utc).timestamp()*1e6) + DAY_US + MARGIN_US
    with read_catalog(archive_db(root),manifest['run_id']) as db:
        from .contracts import select_prefix
        mode = (as_of or 'first-ready') if through_us is not None else 'latest'
        seq,boundary,config = select_prefix(db,through_us,mode,as_of_seq)
        manifest.update(configuration_history=config,as_of_mode='sequence' if as_of_seq is not None else mode,
                        requested_sequence=as_of_seq)
        if seq and not db.execute('SELECT 1 FROM sources WHERE last=? AND cleaned=1',(seq,)).fetchone():
            raise ValueError(f'{root}: verified watermark exceeds archive catalog')
    manifest.update(sealed_through_seq=seq,verified_receive_through_us=boundary,
                    requested_receive_through_us=through_us if through_us is not None else boundary)


def continuous_records(root, manifest, end=None):
    # 所有直接讀取原文的工具和 02 一樣，忽略暫存段並還原歷史引用。
    from .channel_archive import archive_db, read_catalog
    from .legacy_archive import continuous_segment
    continuous_snapshot(root,manifest,None,None)
    high = manifest['sealed_through_seq']
    if end is not None:
        high = min(end,high)
    expected = 1
    while expected<=high:
        with read_catalog(archive_db(root),manifest['run_id']) as db:
            part = db.execute('SELECT name,first,last,digest FROM sources WHERE first=? AND last<=?',(expected,high)).fetchone()
        if not part:
            raise ValueError(f'{root}: missing verified source at {expected}')
        with continuous_segment(root,manifest,part[0],part[1:]) as records:
            for row in records:
                record = row if isinstance(row,dict) else json.loads(row)
                if record['seq']!=expected:
                    raise ValueError(f'{root}: continuous sequence mismatch at {expected}')
                expected += 1
                yield record
        if expected!=part[2]+1:
            raise ValueError(f'{root}: truncated source at {expected}')


def read_runs(source, recover=False, warnings=None, live_day=None, *, through_us=None, as_of=None, as_of_seq=None):
    # 全批次需停止採集；指定日期的主管批次可從已封存範圍唯讀重播。
    source=Path(source); warnings=warnings if warnings is not None else []
    roots=[source] if (source/'manifest.json').exists() else sorted(p.parent for p in source.glob('*/manifest.json'))
    if not roots: raise ValueError('no collector runs found')
    for root in roots:
        manifest=json.loads((root/'manifest.json').read_text())
        if manifest.get('schema_version') not in (2, 3) and manifest.get('raw_schema_version')!=1:
            raise ValueError(f'unsupported raw schema: {root}')
        if manifest.get('archive_id'):
            raise ValueError(f'{root}: capture cohort, select output/raw/merged/{manifest["config"]["family"]}')
        if manifest.get('continuous'):
            continuous_snapshot(root,manifest,live_day,through_us,as_of=as_of,as_of_seq=as_of_seq)
        elif as_of_seq is not None:
            raise ValueError("--as-of-seq requires one continuous archive")
        elif manifest['status'] == 'running' and (live_day or through_us) and manifest.get('schema_version') == 3:
            # 每日重播固定已封存序號，不取得採集鎖，也不開啟尚在寫入的尾段。
            from . import utc
            fixed = manifest.get('capture_mode') == 'sealed_workers'
            day = live_day or utc(through_us-1)
            manifest['sealed_through_seq'] = sealed_snapshot(root,day,fixed,through_us=through_us)
            if through_us is not None:
                manifest['requested_receive_through_us'] = through_us
        elif manifest['status']=='running':
            lock_path = root / '.collector.lock' if manifest.get('schema_version') == 3 else root.parent / '.collector.lock'
            with lock_path.open('a') as lock:
                try: fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
                except BlockingIOError: raise ValueError('stop the collector before processing this run')
            if not recover: raise ValueError('unclean run requires --recover')
            warnings.append({'run':str(root),'reason':'unclean process exit'})
        legacy_capture_bounds(root,manifest)
        yield root,manifest

def check_count(root, manifest, count, recover, warnings):
    # 核對 manifest 與實際 raw 筆數；recover 模式留下警告而不是假裝完整。
    if manifest['status']!='running' and count!=manifest['raw_records']:
        if not recover: raise ValueError('manifest/raw record count mismatch')
        warnings.append({'run':str(root),'reason':'record_count_mismatch','expected':manifest['raw_records'],'actual':count})

def snapshot_records(root, end):
    # 從第一筆預熱狀態，固定末端可讓長時間重播忽略後續新增的封段。
    expected = 1
    manifest = json.loads((root/'manifest.json').read_bytes())
    if manifest.get('continuous'):
        yield from continuous_records(root,manifest,end)
        return
    for name, first, last in catalog_entries(root.resolve(), 0, None, limit=end):
        if first != expected:
            raise ValueError('sealed snapshot sequence mismatch')
        expected = last + 1
        for batch in segment_batches(root, name, first, last):
            yield from batch
