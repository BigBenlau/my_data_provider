"""離線合併已封段的 A/B 原文，依歸檔驗證收據回收工作檔。"""
from contextlib import closing, contextmanager, ExitStack
import json
import math
from pathlib import Path
import time

from common import LOG
from common.segments import validate_worker_mark, worker_stop_bounds
from ...runtime.redundancy import identity
from ...runtime.state import exclusive, publish, read
from ...runtime.network.rest_schedule import Schedule
from ...runtime.replicas.replica_monitor import Monitor
from ..archive.channels import archive_run, verify_range
from ..archive.retention import sync_directory
from ..delivery import MergeStore
from .worker import input_rows, verify_input

SLOTS = ('A', 'B')
SCHEMA = """
CREATE TABLE IF NOT EXISTS capture_segments(
 worker TEXT, first INTEGER, last INTEGER, boundary REAL, digest TEXT, start_output INTEGER, required_output INTEGER,
 cleaned INTEGER DEFAULT 0, PRIMARY KEY(worker,first), UNIQUE(worker,last));
CREATE INDEX IF NOT EXISTS capture_cleanup ON capture_segments(required_output) WHERE cleaned<2;
CREATE INDEX IF NOT EXISTS capture_reserved ON capture_segments(worker) WHERE required_output IS NULL;
CREATE TABLE IF NOT EXISTS capture_frontiers(worker TEXT PRIMARY KEY,boundary REAL);
CREATE TABLE IF NOT EXISTS capture_sort(worker TEXT PRIMARY KEY,last_us INTEGER);
CREATE TABLE IF NOT EXISTS verified_inputs(worker TEXT PRIMARY KEY,last INTEGER);
"""


def marker(folder, slot):
    # 封段進度由 worker 原子發布，缺席時保留其餘席位的資料。
    try:
        value = json.loads((folder / 'sealed.json').read_bytes())
    except FileNotFoundError:
        return None
    if (value.get('worker') != slot or type(value.get('last')) is not int or value['last'] < 0
            or type(value.get('boundary')) not in (int,float) or not math.isfinite(value['boundary'])
            or value['boundary']<0 or type(value.get('stopped')) is not bool):
        raise ValueError(f'invalid worker watermark: {folder}')
    return value


def next_segment(store, slot, mark):
    # 僅接受已發布標記的連續檔；崩潰後從尚未完成的同一份摘要繼續。
    row = store.db.execute('SELECT max(coalesce((SELECT max(last) FROM capture_segments WHERE worker=? AND '
                           'required_output IS NOT NULL),0),coalesce((SELECT last FROM verified_inputs WHERE worker=?),0))',
                           (slot,slot)).fetchone()
    first = row[0] + 1
    if first-1 > mark['last']:
        raise ValueError(f'worker watermark moved backwards: {slot}')
    if first > mark['last']:
        return None
    folder = store.folders.get(slot,store.root/'workers'/slot)
    path = folder / f'{first:020d}.jsonl'
    info = json.loads(path.with_suffix('.ready').read_bytes())
    if (info['worker'] != mark['worker'] or info['first'] != first or type(info['last']) is not int
            or not first <= info['last'] <= mark['last'] or info['boundary'] > mark['boundary']
            or type(info['closed']) not in (int,float)):
        raise ValueError(f'invalid completed segment: {path}')
    return path, dict(info,worker=slot)


def advance(store, slot, boundary):
    # 無資料時也記錄已掃至的封段邊界，即時日期重播可分辨靜默與未合併。
    with store.db:
        store.db.execute('INSERT INTO capture_frontiers VALUES(?,?) ON CONFLICT(worker) DO UPDATE '
                         'SET boundary=max(boundary,excluded.boundary)', (slot,boundary))


def reserve_inputs(store, group):
    # 跨批提交之前鎖定輸入摘要；重試時不能把已消費的前綴換成另一個檔案。
    for path, info in group:
        verify_input(path, info)
    with store.db:
        start = store.db.execute('SELECT written FROM output').fetchone()[0]
        for path, info in group:
            receipt = tuple(info[k] for k in ('worker','first','last','boundary','sha256'))
            store.db.execute('INSERT OR IGNORE INTO capture_segments(worker,first,last,boundary,digest,start_output) '
                             'VALUES(?,?,?,?,?,?)', (*receipt,start))
            expected = store.db.execute('SELECT last,boundary,digest FROM capture_segments WHERE worker=? AND first=?',
                                        receipt[:2]).fetchone()
            if expected != receipt[2:]:
                raise ValueError(f'worker receipt changed: {path}')


class MergeBatch:
    def __init__(self, store, progress):
        # 每路僅預讀一筆；跨檔的一批交付仍原子提交各席位游標。
        self.store = store
        self.progress = progress
        self.rows = []
        self.size = self.completed = 0

    def add(self, slot, record, size):
        # 以雙重上限控制 RAM；本地序號與歸檔收據共用舊版恢復路徑。
        self.rows.append((slot, record))
        self.size += size
        if len(self.rows) >= self.store.options['batch_size'] or self.size >= self.store.options['batch_max_bytes']:
            self.flush()

    def flush(self):
        # 須於分段完成或退出本輪前提交最後一批。
        if self.rows:
            self.store.ingest_ordered(self.rows)
            slot, record = self.rows[-1]
            self.progress('merge', record['delivery_sequence'], slot)
            self.rows.clear()
            self.size = 0

    def finish(self, info, order):
        # 只有整個來源段的最後一筆也已持久提交，才授權後續歸檔校驗及回收。
        self.flush()
        slot = info['worker']
        if self.store.cursor(slot) != info['last']:
            raise OSError(f'worker cursor did not reach sealed end: {slot}')
        self.store.seal()
        db = self.store.db
        with db:
            db.execute('UPDATE capture_segments SET required_output=(SELECT written FROM output) '
                       'WHERE worker=? AND first=?', (slot,info['first']))
            db.execute('INSERT OR REPLACE INTO capture_sort VALUES(?,?)', (slot,order))
            db.execute('INSERT INTO capture_frontiers VALUES(?,?) ON CONFLICT(worker) DO UPDATE '
                       'SET boundary=max(boundary,excluded.boundary)', (slot,info['boundary']))
        self.completed += 1


def worker_stream(store, slot, mark, cutoff, batch, stopped, observed):
    # 沿連續的 delivery_sequence 跨檔讀取。空席位回傳已排空水位；年齡不足的段不可越過。
    if slot=='legacy':
        from .predecessor import legacy_stream
        yield from legacy_stream(store,mark,batch)
        return
    db = store.db
    previous = db.execute('SELECT boundary FROM capture_frontiers WHERE worker=?',(slot,)).fetchone()
    boundary = previous[0] if previous else 0
    last = db.execute('SELECT last_us FROM capture_sort WHERE worker=?',(slot,)).fetchone()
    order = max(last[0] if last else 0, int(boundary * 1_000_000))
    while (item := next_segment(store,slot,mark)):
        path, info = item
        if info.get('cohort_id',mark.get('run_id'))!=mark.get('cohort_id',mark.get('run_id')):
            raise ValueError(f'{slot}: mismatched segment cohort')
        if info['closed'] > cutoff:
            yield int(boundary * 1_000_000), None, 0
            return
        reserve_inputs(store,[item])
        cursor = store.cursor(slot)
        with closing(input_rows(path,info,sized=True)) as rows:
            for record, size in rows:
                # 時鐘倒退仍保留 worker 順序與原接收時間。重開部分段從原文重建同一排序鍵。
                order = max(order, record['local_timestamp'])
                if record['delivery_sequence'] > cursor:
                    if slot in store.folders:
                        record.update(source_run_id=mark['run_id'],source_slot=mark['worker'],
                                      source_cohort_id=mark.get('cohort_id',mark['run_id']))
                    yield order, record, size
        batch.finish(info,order)
        boundary = max(boundary,info['boundary'])
        order = max(order, int(boundary * 1_000_000))
    # 正常封尾且已讀盡的席位在讀標記前不會再接收；重啟的新資料沿用此排序水位。
    boundary = max(mark['boundary'], observed if mark['stopped'] and not store.continuous else 0,boundary)
    advance(store,slot,boundary)
    yield float('inf') if stopped or mark.get('retiring') else int(boundary * 1_000_000), None, 0


def merge_streams(store, marks, cutoff, limit, observed, report, progress):
    # 只有兩路未處理的首筆或可靠水位都在前方，才能分配正式 seq。
    batch = MergeBatch(store, progress)
    stopped = all(mark['stopped'] for mark in marks.values())
    with ExitStack() as stack:
        streams = {s:stack.enter_context(closing(worker_stream(store,s,m,cutoff,batch,stopped,observed)))
                   for s,m in marks.items()}
        heads = {s:next(stream) for s,stream in streams.items()}
        while batch.completed < limit:
            available = [(stamp,s) for s,(stamp,row,_) in heads.items() if row is not None]
            if not available:
                break
            stamp, slot = min(available)
            blocked = {s:frontier for s,(frontier,row,_) in heads.items() if row is None and stamp>=frontier}
            if blocked:
                report.update(blocked_by_frontier_us=blocked,oldest_blocked_receive_us=heads[slot][1]['local_timestamp'])
                break
            _, record, size = heads[slot]
            batch.add(slot, record, size)
            heads[slot] = next(streams[slot])
        report['more_ready'] = batch.completed>=limit and any(row is not None for _,row,_ in heads.values())
        batch.flush()
        store.seal()
    return batch.completed


def clean_workers(store, verified, previous, progress):
    # 刪除授權與實體刪除分兩步，兩者之間中斷可安全重做且不會越過已驗序號。
    query = ('SELECT worker,first,last,digest,cleaned,start_output,required_output FROM capture_segments '
             'WHERE cleaned<2 AND required_output<=? ORDER BY start_output,worker,first')
    # 本輪每個舊收據先核對完，任一歸檔毀損時保留整組待回收來源。
    rechecked = 0
    for *_, start, end in store.db.execute(query,(verified,)):
        if min(end,previous) > max(start,rechecked):
            verify_range(store.root,max(start,rechecked),min(end,previous),progress)
            rechecked = min(end,previous)
    cleaned = 0
    ordered = query.replace('ORDER BY start_output,worker,first','ORDER BY worker,first')
    for slot, first, last, digest, state, start, end in store.db.execute(ordered,(verified,)):
        folder = store.folders.get(slot,store.root/'workers'/slot)
        path = folder/f'{first:020d}.jsonl'
        ready = path.with_suffix('.ready')
        if slot in store.folders and ready.is_file():
            seal = json.loads(ready.read_bytes())
            meta = json.loads((folder.parent.parent/'manifest.json').read_bytes())
            if (seal.get('cohort_id',meta['run_id'])+'/'+seal['worker']!=slot
                    or seal['first']!=first or seal['last']!=last or seal['sha256']!=digest):
                raise ValueError(f'{slot}: cleanup receipt identity changed')
        if not state or path.exists():
            verify_input(path, dict(first=first,last=last,sha256=digest))
        if not state:
            if not ready.is_file():
                raise FileNotFoundError(ready)
            with store.db:
                store.db.execute('UPDATE capture_segments SET cleaned=1 WHERE worker=? AND first=?',(slot,first))
        path.unlink(missing_ok=True)
        ready.unlink(missing_ok=True)
        sync_directory(path.parent)
        with store.db:
            store.db.execute('UPDATE capture_segments SET cleaned=2 WHERE worker=? AND first=?',(slot,first))
            store.db.execute('INSERT INTO verified_inputs VALUES(?,?) ON CONFLICT(worker) DO UPDATE SET '
                             'last=max(last,excluded.last)',(slot,last))
        cleaned += 1
        progress('cleanup', last, slot)
    return cleaned


def finalize_run(store, manifest):
    # 明確要求結束時才鎖定空席位，避免兩個容器暫停重啟時誤封整個批次。
    with ExitStack() as stack:
        marks = {}
        for slot in SLOTS:
            folder = store.root/'workers'/slot
            stack.enter_context(exclusive(folder/'capture.lock'))
            mark = marker(folder,slot)
            marks[slot] = mark
            if not mark or not mark['stopped'] or store.cursor(slot) != mark['last']:
                raise ValueError(f'{slot} still active or sealed input awaiting merge/buffer')
        if store.db.execute('SELECT 1 FROM capture_segments WHERE cleaned<>2 LIMIT 1').fetchone():
            raise ValueError('archive verification or worker cleanup pending')
        monitor = Monitor(store, manifest['config'])
        health = monitor.stopped()
        finalized = time.time_ns()//1000
        end,basis = worker_stop_bounds(manifest,marks,finalized)
        manifest.update(status='stopped', ended_us=end-1, capture_end_us_exclusive=end,
                        capture_end_basis=basis, finalized_us=finalized,
                        raw_records=health['raw_records'], health_at_stop=health)
        publish(store.root/'manifest.json',manifest)


def check_gaps(store):
    # 沿用既有缺口證據與共用 REST 配額，兩個席位都缺少深度增量時請求新快照。
    monitor = Monitor(store,store.config)
    monitor.resolve_gaps()
    requests = monitor.snapshot_requests()
    # 原生序號匯合無法證明價量一致。每來源合併保護請求，排程器仍須取得共用配額。
    now = time.time()
    protections = store.db.execute(
        'SELECT g.feed,max(p.gap) FROM fork_proofs p JOIN gaps g ON g.rowid=p.gap '
        'LEFT JOIN fork_protection f ON f.feed=g.feed WHERE f.gap IS NULL OR '
        '(p.gap>f.gap AND f.requested<=?) GROUP BY g.feed',(now-60,)).fetchall()
    if requests or protections:
        from .cohorts import schedule_path
        with closing(Schedule(schedule_path(store.root),store.config)) as schedule:
            for gap, feed in requests:
                market, symbol, _ = feed.split('/')
                schedule.request_snapshot(market,symbol)
                monitor.snapshot_requested(gap)
            for feed,gap in protections:
                market,symbol,_ = feed.split('/')
                schedule.request_snapshot(market,symbol)
                with store.db:
                    store.db.execute('INSERT OR REPLACE INTO fork_protection VALUES(?,?,?)',(feed,gap,now))


@contextmanager
def job_status(root):
    # 與發布鎖共用生命週期，獨立檢查器能分辨最後一次成功、等待與錯誤。
    path = root/'_state/archive-health.json'
    result = {}
    try:
        yield result
    except Exception as exc:
        publish(path,dict(ok=False, updated=time.time(), error=str(exc)))
        raise
    else:
        publish(path,dict(ok=True, updated=time.time(), **result))


def progress_reporter(root, run_id):
    # 長輪次每 30 秒最多發布一次已完成的工作，探針讀檔即可觀察批內進度。
    next_report = time.monotonic() + 30
    def record(phase, seq, worker=None):
        # 合併與回收用各席的交付序號，歸檔與重驗用正式序號。
        nonlocal next_report
        now = time.monotonic()
        if now >= next_report:
            next_report = now + 30
            try:
                publish(root/'_state/archive-progress.json',
                        dict(run_id=run_id, updated=time.time(), phase=phase, seq=seq, worker=worker))
            except OSError as exc:
                LOG.warning('event=archive_progress_unwritable reason=%s', exc)
    return record


def merge_once(root, buffer_seconds=300, finalize=False, limit=64):
    # 合併器可由 cron 或常駐容器執行；磁碟、收據或校驗失敗保留待處理輸入。
    if not 180 <= buffer_seconds <= 300:
        raise ValueError('buffer must be 180..300 seconds')
    root = Path(root).resolve()
    with exclusive(root/'.collector.lock',shared=True), exclusive(root/'_state'/'merge.lock'):
        manifest = json.loads((root/'manifest.json').read_bytes())
        if manifest.get('archive_id'):
            raise ValueError('capture cohort belongs to the persistent merger; use output/raw/merged/<exchange>')
        if manifest.get('capture_mode') != 'sealed_workers' or manifest.get('archive_layout_version') != 2:
            raise ValueError('merge-once requires a daily-archive capture run; finish older runs with their original release')
        receipt = read(root/'_state/reclaim.json')
        if receipt:
            if (manifest.get('status')!='stopped' or receipt.get('run_id')!=manifest['run_id']
                    or receipt.get('status') not in ('verified','complete') or receipt.get('raw_records')!=manifest['raw_records']):
                raise ValueError('inconsistent reclamation receipt')
            return dict(groups=0,segments=0,cleaned=0,verified_through_seq=manifest['raw_records'])
        with job_status(root) as report:
            return merge_run(root,manifest,buffer_seconds,finalize,limit,report)


def merge_run(root, manifest, buffer_seconds, finalize, limit, report):
    # 收據尚未完成結案回收時，沿用原寫入者身分處理兩席水位。
    if manifest.get('continuous'):
        from .cohorts import collect
        return collect(root,manifest,buffer_seconds,limit,report,finalize)
    if manifest.get('identity') != identity(manifest['config']):
        raise ValueError('capture code or configuration mismatch; use the release that created this run')
    marks = {slot: marker(root/'workers'/slot,slot) for slot in SLOTS}
    observed = time.time()
    for slot,mark in marks.items():
        if mark:
            validate_worker_mark(manifest,slot,mark,time.time_ns()//1000)
    if not all(marks.values()):
        if finalize:
            raise ValueError('both worker watermarks required for finalization')
        report.update(waiting_for=[slot for slot, mark in marks.items() if mark is None], groups=0, cleaned=0)
        return report
    with closing(MergeStore(root,manifest['config'])) as store:
        return merge_marked(store,manifest,marks,buffer_seconds,limit,observed,report,finalize)


def merge_marked(store, manifest, marks, buffer_seconds, limit, observed, report, finalize):
    # 通過席位身分與時界核對後才開啟交付、歸檔與原檔回收。
    root = store.root
    progress = progress_reporter(root, manifest['run_id'])
    store.db.executescript(SCHEMA)
    groups = merge_streams(store, marks, observed-buffer_seconds, limit, observed, report, progress)
    check_gaps(store)
    if manifest.get('fresh_archive') and not manifest.get('first_received_us'):
        # 只在獨立新歸檔依第一筆正式原文起算，建置和等待配額的時間不納入覆蓋。
        row = store.db.execute("SELECT value FROM totals WHERE name='first_received_us'").fetchone()
        if row:
            publish(root/'manifest.json',dict(manifest,started_us=row[0],first_received_us=row[0]))
    result = archive_run(root,buffer_seconds,limit=limit,progress=progress)
    cleaned = clean_workers(store,result['verified_through_seq'],result['previous_verified_seq'],progress)
    if finalize and manifest['status'] != 'stopped':
        finalize_run(store,manifest)
    if store.continuous:
        from .cohorts import publish_coverage
        with store.db:
            store.archive.confirm_links()
        boundary = publish_coverage(store,marks,result)
        maintenance = store.archive.prune(boundary,result['verified_through_seq'],store.options['archive_batch_size'])
        from .cohorts import backlog
        report.update(backlog(store,marks))
    else:
        maintenance = store.archive.maintain(store.options)
    report.update(result,groups=groups,cleaned=cleaned,index_maintenance=maintenance)
    # 收尾可能再次核對缺口，發布健康檔前取最後狀態。
    rows = store.db.execute("SELECT feed,sum(resolved=0),sum(resolved=2) FROM gaps "
                            "WHERE worker='__merged__' AND resolved<>1 GROUP BY feed ORDER BY feed")
    report['merged_sequence_gaps'] = {feed: dict(pending=pending, uncovered=uncovered)
                                      for feed, pending, uncovered in rows}
    LOG.info('event=worker_merge_complete groups=%d cleaned=%d archive_seq=%d',
             groups,cleaned,result['verified_through_seq'])
    return report
