"""把已登記採集批次交給同一交易所的正式寫入者。"""
from contextlib import closing
import os
from pathlib import Path
import time

from common.contracts import cohort, cohort_id, publish_prefix
from common.segments import validate_worker_mark
from ...runtime.state import exclusive, publish, read
from ..archive.channels import directory, catalog
from ..delivery import MergeStore


def attach(batch, archive, config, *, image_code=None, previous=None):
    # 啟動 worker 前先登記其批次；同一鎖使合併器永遠在固定的來源集合上推進。
    from ...runtime.state import initialize_run
    source = archive/'inputs'/batch.parent.name
    directory(archive/'_state')
    with exclusive(archive/'_state/merge.lock',wait=True):
        if batch.exists() and batch.resolve()!=source.resolve():
            raise ValueError(f'{batch}: use rotate --from to adopt an existing collector')
        initialize_run(source,config,image_code=image_code,previous=previous or {})
        incoming = read(source/'manifest.json')
        manifest = read(archive/'manifest.json')
        if not manifest:
            initialize_run(archive,config,continuous=True,image_code=image_code)
            manifest = read(archive/'manifest.json')
        if not manifest.get('continuous') or manifest['config']['family']!=config['family']:
            raise ValueError(f'incompatible continuous archive: {archive}')
        if (incoming.get('archive_id',manifest['run_id'])!=manifest['run_id']
                or previous and previous.get('archive_id',manifest['run_id'])!=manifest['run_id']):
            raise ValueError(f'{source}: wrong archive identity')
        if manifest['identity']!=incoming['identity']:
            publish(archive/'manifest.json',dict(manifest,config=config,identity=incoming['identity']))
            publish(archive/'_state/config.json',config)
        publish(source/'manifest.json',dict(incoming,archive_id=manifest['run_id']))
        registry = archive/'_state/cohorts.json'
        active = read(registry)
        if source.name in active.values() and active.get(cohort_id(incoming))!=source.name:
            raise ValueError(f'{source}: duplicated cohort directory')
        if active.get(cohort_id(incoming),source.name)!=source.name:
            raise ValueError('duplicate cohort identity')
        active[cohort_id(incoming)] = source.name
        publish(registry,active)
        if not batch.exists():
            batch.symlink_to(os.path.relpath(source,batch.parent),target_is_directory=True)
        return archive


def worker_marks(store, root, manifest, observed):
    # 日期目錄只是路徑；所有封段及進度均以不可重用的 cohort_id 驗證。
    from .merge import marker, SLOTS
    marks = {}
    for rid,name in read(root/'_state/cohorts.json').items():
        folder = root/'inputs'/name
        source = read(folder/'manifest.json')
        if (cohort_id(source)!=rid or source.get('archive_id')!=manifest['run_id']
                or source['config']['family']!=manifest['config']['family']):
            raise ValueError(f'{folder}: registered capture identity mismatch')
        for slot in SLOTS:
            key = f'{rid}/{slot}'
            store.folders[key] = folder/'workers'/slot
            mark = marker(store.folders[key],slot)
            if mark:
                if cohort_id(mark)!=rid or mark.get('run_id')!=source['run_id']:
                    raise ValueError(f'{key}: sealed data belongs to another run')
                validate_worker_mark(source,slot,mark,int(observed*1e6))
                mark['retiring'] = mark['stopped'] and (folder/'retiring.json').exists()
            marks[key] = mark
    return marks


def collect(root, manifest, buffer_seconds, limit, report, finalize):
    # 跨批共用一份 outbox、正式序號及近期索引。首次升級另讀既有不可變歸檔。
    from .merge import merge_marked, SCHEMA
    if finalize:
        raise ValueError('retire the capture cohort; the continuous archive remains available')
    observed = time.time()
    with closing(MergeStore(root,manifest['config'],continuous=True)) as store:
        store.db.executescript(SCHEMA)
        marks = worker_marks(store,root,manifest,observed)
        if (root/'archive/catalog.sqlite').is_file():
            from common.channel_archive import archive_db, read_catalog
            with read_catalog(archive_db(root),manifest['run_id']) as db:
                end = db.execute('SELECT coalesce(max(last),0) FROM sources').fetchone()[0]
            written = store.db.execute('SELECT written FROM output').fetchone()[0]
            prefix = manifest.get('predecessor',{}).get('prefix',0)
            if end>max(written,prefix) or (end<prefix):
                raise ValueError(f'{root}: merge cursor does not match archived output')
        if manifest.get('predecessor'):
            from .predecessor import prepare
            prepare(store,manifest,marks)
        if not marks or not all(marks.values()):
            report.update(waiting_for=[key for key,mark in marks.items() if not mark],groups=0)
            return report
        result = merge_marked(store,manifest,marks,buffer_seconds,limit,observed,report,False)
        if getattr(store,'legacy_backlog',False) and store.cursor('legacy')==marks['legacy']['last']:
            result['more_ready'] = True
        return result


def registrations(root, rid):
    # 退役之後仍保存原始批次 manifest，不以目前活躍清單倒推已停採的來源。
    for path in sorted((root/'inputs').glob('*/manifest.json')):
        meta = read(path)
        if meta.get('archive_id')==rid:
            yield cohort(meta)


def publish_coverage(store, marks, result):
    # 發布水位與已驗證序號的配對，02 不會讀到本輪未完成的分段。
    db = store.db
    frontiers = {key:row[0] for key in marks
                 if (row:=db.execute('SELECT boundary FROM capture_frontiers WHERE worker=?',(key,)).fetchone())}
    pending = db.execute('SELECT 1 FROM segments WHERE compressed<>2 LIMIT 1').fetchone()
    active = [frontiers.get(k,0) for k,m in marks.items() if not m.get('retiring') or store.cursor(k)<m['last']]
    boundary = min(active,default=min((frontiers.get(k,0) for k in marks),default=0))
    if not pending:
        if 'legacy' in marks:
            from .predecessor import checkpoint
            checkpoint(store,marks['legacy'],result['verified_through_seq'])
        rid = read(store.root/'manifest.json')['run_id']
        seq = result['verified_through_seq']
        with closing(catalog(store.root,rid)) as db,db:
            db.execute('INSERT INTO verified VALUES(?,?) ON CONFLICT(seq) DO UPDATE SET '
                       'through_us=max(through_us,excluded.through_us)',(seq,int(boundary*1e6)))
            through = db.execute('SELECT through_us FROM verified WHERE seq=?',(seq,)).fetchone()[0]
            publish_prefix(db,seq,through,list(registrations(store.root,rid)))
        publish(store.root/'_state/verified.json',dict(through_us=through,seq=seq,run_id=rid))
    return boundary


def backlog(store, marks):
    # 以輸入游標及驗證收據觀察待處理量，Linux 用目前常駐記憶體，其他平台列峰值。
    import resource
    import sys
    metrics = dict(pending_inputs=sum(m['last']-store.cursor(k) for k,m in marks.items()),
                   pending_segments=store.db.execute('SELECT count(*) FROM capture_segments WHERE cleaned<2').fetchone()[0],
                   peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024))
    if Path('/proc/self/statm').exists():
        metrics['rss_bytes'] = int(Path('/proc/self/statm').read_text().split()[1])*os.sysconf('SC_PAGE_SIZE')
    metrics['verified_inputs'] = {k:row[0] for k in marks if
                                  (row:=store.db.execute('SELECT last FROM verified_inputs WHERE worker=?',(k,)).fetchone())}
    return metrics


def archive_root(root):
    # 主機依批次連結所指向的實體目錄反查正式歸檔。
    return Path(root).resolve().parents[1]


def schedule_path(root):
    # 首次交接沿用已在扣額的同一個 SQLite。之後所有席位掛載同一排程目錄。
    override = os.environ.get('COLLECTOR_QUOTA')
    if override:
        return Path(override)/'schedule.sqlite'
    root = Path(root).resolve()
    base = archive_root(root) if read(root/'manifest.json').get('archive_id') else root
    owner = read(base/'_state/quota.json')
    return (base.parent.parent/owner['path'] if owner else base/'_state')/'schedule.sqlite'


def delivered(archive, manifest, end):
    # 收據以新席位提交過的事件和驗證過的整段為準，全數副本也可證明交付。
    from ..archive.reclaim import connect
    with connect(archive/'_state/merge.sqlite') as db:
        lanes = [f"{cohort_id(manifest)}/{s}" for s in ('A','B')]
        rows = db.execute('SELECT DISTINCT s.worker FROM source_counts s JOIN verified_inputs v USING(worker) '
                          'WHERE s.worker IN (?,?) AND s.first_input<=v.last AND s.first_seq<=?',(*lanes,end))
        done = {key for key, in rows}
    return [f'{slot}: awaiting verified delivery' for slot in ('A','B') if f"{cohort_id(manifest)}/{slot}" not in done]


def drained(source, archive, rid):
    # 封尾後新舊雙方均核對各席游標，禁止以另一席已驗證的歸檔代替本批交付。
    from ..archive.reclaim import connect
    marks = {}
    with connect(archive/'_state/merge.sqlite') as db:
        for slot in ('A','B'):
            folder = source/'workers'/slot
            mark = read(folder/'sealed.json')
            if mark.get('worker')!=slot or cohort_id(mark)!=rid or mark.get('stopped') is not True:
                raise ValueError(f'{rid}/{slot}: invalid final watermark')
            last = mark['last']
            key = f'{rid}/{slot}'
            row = db.execute('SELECT cursor,last FROM inputs JOIN verified_inputs USING(worker) WHERE worker=?',(key,)).fetchone()
            if (row or (0,0))!=(last,last) or any(folder.glob('*.jsonl*')) or any(folder.glob('*.ready')) or (folder/'pending.json').exists():
                raise ValueError(f'{key}: awaiting verified final segment')
            with connect(source/'_spool'/slot/'spool.sqlite') as spool:
                if (spool.execute('SELECT seq,ack FROM state').fetchall()!=[(last,last)]
                        or spool.execute('SELECT 1 FROM items LIMIT 1').fetchone()):
                    raise ValueError(f'{key}: unacknowledged spool')
            marks[slot] = mark
    return marks


def retire(source):
    # 狀態先落盤，重試只刪原先核對過且不再有寫入者的兩個工作庫。
    from common.segments import worker_stop_bounds
    from ..archive.reclaim import checkpoint_files, file_id, has_sidecar
    from ..archive.retention import sync_directory
    source = source.resolve()
    archive = archive_root(source)
    with exclusive(archive/'_state/merge.lock',wait=True), exclusive(source/'.collector.lock'):
        manifest = read(source/'manifest.json')
        rid = cohort_id(manifest)
        registry = archive/'_state/cohorts.json'
        active = read(registry)
        if manifest['archive_id']!=read(archive/'manifest.json')['run_id']:
            raise ValueError(f'{source}: wrong archive')
        receipt = source/'_state/reclaim.json'
        proof = read(receipt)
        if not proof:
            if active.get(rid)!=source.name or not (source/'retiring.json').exists():
                raise ValueError(f'{source}: unregistered retiring cohort')
            marks = drained(source,archive,rid)
            now = time.time_ns()//1000
            end,basis = worker_stop_bounds(manifest,marks,now)
            files = checkpoint_files(source,['_spool/A/spool.sqlite','_spool/B/spool.sqlite'])
            publish(source/'manifest.json',dict(manifest,status='stopped',ended_us=end-1,capture_end_us_exclusive=end,
                    capture_end_basis=basis,finalized_us=now))
            proof = dict(run_id=manifest['run_id'],cohort_id=rid,status='verified',files=files)
            publish(receipt,proof)
        if cohort_id(proof)!=rid or proof['run_id']!=manifest['run_id'] or active.get(rid,source.name)!=source.name:
            raise ValueError('wrong retirement receipt')
        active.pop(rid,None)
        publish(registry,active)
        for name,expected in proof['files'].items():
            path = source/name
            if name not in ('_spool/A/spool.sqlite','_spool/B/spool.sqlite') or path.resolve()!=path or has_sidecar(path):
                raise ValueError(f'{path}: unsafe spool location or sidecar')
            if path.exists():
                if file_id(path)!=expected:
                    raise ValueError(f'{path}: spool changed after verification')
                path.unlink()
                sync_directory(path.parent)
        proof.update(status='complete',removed_bytes=sum(row[2] for row in proof['files'].values()))
        publish(receipt,proof)
        return proof
