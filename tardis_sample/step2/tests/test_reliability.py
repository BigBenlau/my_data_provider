"""實際運行問題的回歸：修復風暴、持久化積壓、歷史索引與封存重播。"""
import importlib
import asyncio
import fcntl
import csv
import gzip
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from types import SimpleNamespace
import test_redundancy as fixtures
from test_redundancy import config, event, send
key = importlib.import_module('01_collector.runtime.network.transport').key
Spool = importlib.import_module("01_collector.storage.delivery").Spool
monitor_module = importlib.import_module("01_collector.runtime.replicas.replica_monitor")
Monitor = monitor_module.Monitor
DEFAULTS = importlib.import_module("01_collector.runtime.redundancy").DEFAULTS
Schedule = importlib.import_module("01_collector.runtime.network.rest_schedule").Schedule
from common.raw_reader import read_records
worker_module = importlib.import_module("01_collector.runtime.worker")
Worker = worker_module.Worker


class RepairTests(unittest.TestCase):
    """整組收訊與新 session 寬限期避免冷門商品造成連鎖重連。"""
    setUp = fixtures.MergeTests.setUp
    tearDown = fixtures.MergeTests.tearDown


    def monitor(self):
        # 同條連線包含活躍 SOL 與靜默 GRT，模擬實際修復風暴的條件。
        self.config['market_settings'] = {'binance-futures': dict(symbols=['SOLUSDT', 'GRTUSDT'], channels=['trade'])}
        self.config['markets'] = ['binance-futures']
        return Monitor(self.store, self.config)

    def state(self, now, received, counter=10, session='s'):
        # 狀態包含真正回報時間及連線起點，不讓舊狀態冒充新收訊。
        return dict(reported_at=now, feeds={f'binance-futures/{symbol}/trade': dict(
            connected=True, subscribed=True, session=session, session_started_us=int((now-100)*1e6),
            last_data_us=int((received if symbol == 'SOLUSDT' else now-100)*1e6), received=counter)
            for symbol in ('SOLUSDT', 'GRTUSDT')})





    def test_stopped_report_keeps_missing_required_sources(self):
        # 停止狀態不能掩蓋整段採集沒有取得必要來源的事實。
        monitor = self.monitor(); report = monitor.stopped()
        self.assertEqual(report['status'], 'stopped')
        self.assertEqual(report['data_quality'], 'incomplete')
        self.assertIn('binance-futures/SOLUSDT/trade', report['missing_required_sources'])

    def test_coinbase_heartbeat_is_not_counted_as_market_data(self):
        # 心跳只更新協議進度，不製造正式行情或共同事件證據。
        feed = dict(exchange='coinbase',symbol='BTC-USD',channel='matches')
        target = SimpleNamespace(stats={key(feed):dict(received=0)})
        Worker.application_control(target,dict(feeds=[feed]),dict(type='heartbeat',product_id='BTC-USD',last_trade_id=50,sequence=80))
        self.assertEqual(target.stats[key(feed)]['received'],0)
        self.assertEqual(target.stats[key(feed)]['heartbeat_trade_id'],50)

    def test_only_okx_credits_a_plain_pong(self):
        # 同一純文字回覆只能更新對應協議的傳輸健康，兩個市場的行情計數皆維持零。
        for family in ('okx', 'bybit'):
            group = fixtures.feed_groups(config(family))[0]
            feed = group['feeds'][0]
            worker = Worker.__new__(Worker)
            worker.stats = {key(feed): {'received': 0}}
            for kind, data in ((worker_module.aiohttp.WSMsgType.TEXT, 'pong'),
                               (worker_module.aiohttp.WSMsgType.BINARY, b'pong')):
                message = SimpleNamespace(type=kind, data=data)
                self.assertEqual(worker.message(message, group, 'test', 'session'), 0)
                self.assertEqual('last_control_us' in worker.stats[key(feed)], family == 'okx')
                self.assertEqual(worker.stats[key(feed)]['received'], 0)




class PersistenceTests(unittest.TestCase):
    """歷史去重、分類及 CSV 復原不能因效能優化而失去語義。"""
    setUp = fixtures.MergeTests.setUp
    tearDown = fixtures.MergeTests.tearDown
    manifest = fixtures.MergeTests.manifest

    def age(self):
        # 只調整測試觀察時間，讓小 fixture 走到真實歷史封存路徑。
        with self.store.db:
            self.store.db.execute('UPDATE seen SET received=1')
            self.store.db.execute('UPDATE observations SET observed=1')

    def test_archive_late_copy_and_conflict(self):
        # 熱索引移除後仍識別舊副本，較晚的不同價量必須保存。
        original = event(); send(self.store, 'a', [original]); self.age()
        self.assertEqual(self.store.archive.move(60), 1)
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM seen').fetchone()[0], 0)
        send(self.store, 'b', [original]); self.assertEqual(self.store.db.execute('SELECT written FROM output').fetchone()[0], 1)
        send(self.store, 'b', [dict(original, raw=original['raw'].replace('100.000001','100.000002'))], 2)
        self.assertEqual(self.store.db.execute('SELECT written FROM output').fetchone()[0], 2)
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM conflicts').fetchone()[0], 1)

    def deny_delete(self, action, table, column, database, trigger):
        # 在歷史副本提交後注入刪除失敗，模擬跨資料庫邊界崩潰。
        return sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_DELETE and database == 'main' else sqlite3.SQLITE_OK

    def test_archive_crash_between_copy_and_delete(self):
        # 複製與刪除之間失敗最多留兩份索引，不能遺失去重證據。
        original = event(); send(self.store, 'a', [original]); self.age()
        self.store.db.set_authorizer(self.deny_delete)
        with self.assertRaises(sqlite3.DatabaseError): self.store.archive.move(60)
        self.store.db.set_authorizer(None)
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM archive.seen').fetchone()[0], 1)
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM seen').fetchone()[0], 1)
        self.assertEqual(self.store.archive.move(60), 1)
        send(self.store, 'b', [original]); self.assertEqual(self.store.db.execute('SELECT written FROM output').fetchone()[0], 1)

    def test_archived_edges_still_resolve_gaps(self):
        # 舊邊已封存時仍可證明完整序號鏈，不能只看熱索引誤報缺口。
        send(self.store, 'a', [event('depth@0ms', n) for n in (1, 3)])
        send(self.store, 'b', [event('depth@0ms', n) for n in (1, 2, 3)])
        self.age(); self.store.archive.move(60)
        self.assertEqual(Monitor(self.store, self.config).resolve_gaps(), [])
        self.assertTrue(all(r[0] == 1 for r in self.store.db.execute('SELECT resolved FROM gaps')))

    def test_seal_rename_crash_recovers_segment_catalog(self):
        # 封存已改名、資料庫尚未提交時重啟，CSV 必須仍看得到完整段。
        MergeStore = importlib.import_module("01_collector.storage.delivery").MergeStore
        send(self.store, 'a', [event()])
        name = self.store.db.execute('SELECT path FROM output').fetchone()[0]
        path = self.root/name; path.rename(path.with_suffix(''))
        self.store.db.close(); self.store = MergeStore(self.root, self.config)
        self.assertEqual(self.store.db.execute('SELECT last_seq FROM segments').fetchone()[0], 1)
        self.assertIsNone(self.store.db.execute('SELECT path FROM output').fetchone()[0])

    def test_timestamp_variant_preserves_both_originals(self):
        # 同一更新的發布時間差只分類，正式原文與嚴格衝突證據仍保留。
        left = event('depth@100ms', market='binance'); native = json.loads(left['raw']); native['data']['E'] += 1
        right = dict(left, raw=json.dumps(native)); send(self.store, 'a', [left]); send(self.store, 'b', [right])
        self.store.seal(); self.manifest(left['local_timestamp']); records = list(read_records(self.root))
        self.assertEqual([r['raw'] for r in records], [left['raw'], right['raw']])
        self.assertEqual(records[1]['conflict_category'], 'publication_timestamp_variant')
        self.assertTrue(records[1]['content_conflict'])



    def test_daily_archive_appends_late_delivery_in_sequence(self):
        # 將午夜前後與遲交放入同一批，驗證實體分日、全域排序及每日單檔續寫。
        midnight = 1704067200000000
        days = ['2023-12-31', '2024-01-01']
        send(self.store, 'a', [event(number=i, local=t) for i, t in
                               enumerate((midnight-1, midnight, midnight-2), 1)])
        self.store.seal()
        self.manifest(midnight-1)
        raw = self.root/'raw'
        groups = {day: sorted(json.loads(p.read_text())['seq'] for p in (raw/day).glob('*.jsonl')) for day in days}
        self.assertEqual(groups, {days[0]: [1, 3], days[1]: [2]})
        self.assertEqual([r['seq'] for r in read_records(self.root)], [1, 2, 3])
        send(self.store,'a',[event(number=4,local=midnight-3)],4)
        self.store.seal()
        self.manifest(midnight-1)
        manifest = self.root/'manifest.json'
        value = json.loads(manifest.read_bytes())
        fixtures.atomic_json(manifest, dict(value,archive_layout_version=2,capture_mode='sealed_workers'))
        archive = importlib.import_module('01_collector.storage.archive.channels')
        archive.archive_run(self.root)
        archive.archive_run(self.root)
        for day, seqs in zip(days, ([1,3,4], [2])):
            with gzip.open(self.root/'archive'/(day+'.jsonl.gz'),'rt') as stream:
                self.assertEqual([json.loads(line)['seq'] for line in stream],seqs)
        self.assertEqual([r['seq'] for r in read_records(self.root)],[1,2,3,4])

    def test_midnight_partial_commit_recovers_remaining_outbox(self):
        # 首日已持久化後次日寫入失敗，重開主管只補剩餘原文，重送也不重複發布。
        midnight = 1704067200000000
        events = [event(number=i, local=t) for i, t in enumerate((midnight-1, midnight), 1)]
        write = self.store.write_segment
        def fail_next_day(rows, day, received):
            # 只在第二天注入磁碟故障，檢查兩次提交之間的恢復點。
            if day == '2024-01-01':
                raise OSError('disk full')
            return write(rows, day, received)
        with patch.object(self.store, 'write_segment', side_effect=fail_next_day):
            with self.assertRaises(fixtures.StorageError):
                send(self.store, 'a', events)
        self.assertEqual(self.store.db.execute('SELECT seq FROM outbox').fetchall(), [(2,)])
        self.store.db.close()
        self.store = fixtures.MergeStore(self.root, self.config)
        self.assertEqual(send(self.store, 'a', events), 2)
        self.store.seal()
        self.manifest(midnight-1)
        self.assertEqual([r['seq'] for r in read_records(self.root)], [1, 2])

    def test_daily_live_snapshot_and_state_before_midnight(self):
        # 午夜前的 last_price 須帶入午夜後首筆標記價，收件跨日至隔天的成交仍依交易時間歸檔。
        norm = importlib.import_module('02_normalize_tardis.normalization')
        midnight = 1704067200000000
        day = '2024-01-01'
        def message(channel, local, **data):
            # 保留各頻道的原生外殼，讓正式採集和正規化驗證都實際運作。
            record = event(channel, local=local)
            native = json.loads(record['raw'])
            native['data'].update(data)
            return dict(record, raw=json.dumps(native))
        prior = message('ticker', midnight-1, E=midnight//1000-1)
        mark = message('markPrice@1s', midnight, e='markPriceUpdate', E=midnight//1000, p='98', i='99')
        trade = message('trade', midnight+86400000000, T=midnight//1000+1000)
        send(self.store, 'a', [prior, mark])
        self.manifest(midnight-1)
        path = self.root/'manifest.json'
        fixtures.atomic_json(path, dict(json.loads(path.read_text()), status='running'))
        with self.assertRaisesRegex(ValueError, 'open segment'):
            norm.replay(norm.mapper_for('binance'), self.root, self.root/'premature', day=day)
        send(self.store, 'a', [trade], 3)
        self.store.seal()
        send(self.store, 'a', [message('trade',midnight+86400000001,t=4,T=(midnight+86400000000)//1000)], 4)
        with self.assertRaisesRegex(ValueError,'open segment'):
            norm.replay(norm.mapper_for('binance'),self.root,self.root/'before-margin',day=day)
        self.store.seal()
        send(self.store,'a',[event(number=5,local=midnight+86400000000+121000000)],5)
        output = self.root/'dated'
        report = norm.replay(norm.mapper_for('binance'), self.root, output, day=day)
        self.assertEqual(report['inputs'][0]['sealed_through_seq'], 4)
        self.assertEqual(report['raw_records'], 4)
        self.assertTrue(all(p.name.startswith(day) for p in output.rglob('*.csv')))
        with next((output/'binance-futures/derivative_ticker').glob('*.csv')).open() as handle:
            self.assertEqual([(r['mark_price'], r['last_price']) for r in csv.DictReader(handle)], [('98', '100')])
        with next((output/'binance-futures/trades').glob('*.csv')).open() as handle:
            self.assertEqual(len(list(csv.DictReader(handle))), 1)
        self.store.seal()
        self.manifest(midnight-1)
        full = self.root/'stopped'
        norm.replay(norm.mapper_for('binance'), self.root, full, start=midnight, end=midnight+86400000000)
        self.assertEqual({p.relative_to(output):p.read_bytes() for p in output.rglob('*.csv')},
                         {p.relative_to(full):p.read_bytes() for p in full.rglob('*.csv')})

    def test_sealed_backup_without_sqlite(self):
        # 唯讀備份僅有 manifest 與 JSONL 也可重建；宣告多一筆須揭露截斷。
        import shutil
        norm = importlib.import_module('02_normalize_tardis.normalization')
        started = 1704067199000000
        send(self.store, 'a', [event(local=started)])
        self.store.seal(); self.manifest(started)
        backup = self.root / 'backup'
        shutil.copytree(self.root / 'raw', backup / 'raw')
        shutil.copy2(self.root / 'manifest.json', backup / 'manifest.json')
        target = self.root / 'csv'
        self.assertEqual(norm.replay(norm.mapper_for('binance'), backup, target)['raw_records'], 1)
        path = backup / 'manifest.json'
        manifest = json.loads(path.read_text())
        manifest['raw_records'] += 1
        path.write_text(json.dumps(manifest))
        repeated = norm.replay(norm.mapper_for('binance'), backup, self.root/'short')
        self.assertEqual(repeated['raw_records'], 1)
        self.assertTrue(repeated['recovery_warnings'])

    def test_binary_keys_and_legacy_text_store(self):
        # 新索引壓緊雜湊，非典型原生字串保留；舊版文字資料庫繼續辨識同一副本。
        MergeStore = importlib.import_module("01_collector.storage.delivery").MergeStore
        database = importlib.import_module("01_collector.storage.delivery").database
        original = event()
        send(self.store, 'a', [original])
        types = self.store.db.execute('SELECT typeof(feed),typeof(ident),length(digest) FROM seen').fetchone()
        self.assertEqual(types, ('integer', 'blob', 32))
        self.assertEqual(self.store.packed_key('AB' * 16), 'AB' * 16)
        self.assertEqual(self.store.packed_key('0 ' * 16), '0 ' * 16)
        root = self.root / 'legacy'
        db = database(root / '_state/merge.sqlite')
        db.execute('CREATE TABLE seen(seq INTEGER PRIMARY KEY,feed TEXT,ident TEXT,digest TEXT,strong INTEGER,received INTEGER)')
        db.close()
        old = MergeStore(root, self.config)
        try:
            send(old, 'a', [original]); send(old, 'b', [original])
            self.assertEqual(old.db.execute('SELECT count(*),typeof(feed),length(digest) FROM seen').fetchone(), (1, 'text', 64))
            self.assertEqual(old.observed_feeds(), {'binance-futures/BTCUSDT/trade'})
        finally:
            old.close()





class QueueAndCapacityTests(unittest.TestCase):
    """佇列容量與初始化進度在失敗／重送後仍保持正確。"""
    def test_spool_usage_survives_restart_and_rebuilds_after_legacy_writer(self):
        # 模擬舊版清理資料只更新游標；第一次重算並校準，下一次重啟只讀計數。
        module = importlib.import_module('01_collector.storage.delivery')
        with tempfile.TemporaryDirectory() as root:
            options = dict(DEFAULTS, min_free_gib=.00001)
            spool = Spool(root, options)
            spool.emit(dict(event(), note='原文')); spool.emit(event(number=2)); spool.close()
            with spool.db:
                spool.db.execute('DELETE FROM items WHERE seq=1')
                spool.db.execute('UPDATE state SET ack=1')
            size = spool.db.execute('SELECT length(cast(payload AS BLOB)) FROM items').fetchone()[0]
            spool.db.close()
            original = module.database
            statements = []
            def traced(path):
                # 記錄實際 SQL，驗證正常重啟與整批 ACK 都免於重讀整段 payload。
                db = original(path); db.set_trace_callback(statements.append)
                return db
            with patch.object(module, 'database', traced):
                for rebuild in (True, False):
                    statements.clear()
                    spool = Spool(root, options)
                    self.assertEqual((spool.written, spool.ack, spool.bytes), (2, 1, size))
                    self.assertEqual(any('sum(length' in sql for sql in statements), rebuild)
                    if not rebuild:
                        statements.clear(); spool.acknowledge(2)
                        self.assertFalse(any('sum(length' in sql for sql in statements))
                        self.assertEqual(spool.bytes, 0)
                    spool.close(); spool.db.close()

    def test_transient_full_spool_can_drain_and_resume_in_order(self):
        # 用真實背景寫入執行緒填滿一筆額度，延後 ACK 再核對下一筆仍可恢復。
        with tempfile.TemporaryDirectory() as root:
            options = dict(DEFAULTS, batch_size=1, min_free_gib=.00001, spool_capacity_wait_seconds=2)
            spool = Spool(root, options)
            record = event()
            options['spool_max_bytes'] = len(json.dumps(dict(record, delivery_sequence=1)).encode()) + 5
            spool.emit(record); spool.emit(record)
            deadline = time.monotonic() + 2
            while not spool.capacity_waits and time.monotonic() < deadline:
                time.sleep(.005)
            self.assertEqual(spool.capacity_waits, 1)
            self.assertEqual([r['seq'] for r in fixtures.pending(spool)], [1])
            spool.acknowledge(1)
            spool.close(); spool.db.close()
            restored = Spool(root, options)
            self.assertEqual((restored.ack, restored.written), (1, 2))
            self.assertEqual(fixtures.pending(restored)[0]['record']['raw'], record['raw'])
            restored.close(); restored.db.close()

    def test_prolonged_full_spool_preserves_unacknowledged_prefix(self):
        # 逾時仍受硬額度限制，已經落盤的首筆不會被覆寫或誤報已確認。
        with tempfile.TemporaryDirectory() as root:
            record = event()
            options = dict(DEFAULTS, batch_size=1, min_free_gib=.00001, spool_capacity_wait_seconds=.02,
                           spool_max_bytes=len(json.dumps(dict(record, delivery_sequence=1)).encode()) + 5)
            spool = Spool(root, options)
            spool.emit(record); spool.emit(record)
            with self.assertRaisesRegex(fixtures.StorageError, 'exceeds capacity'):
                spool.close()
            self.assertEqual((spool.ack, spool.written, spool.capacity_waits), (0, 1, 1))
            self.assertEqual(fixtures.pending(spool)[0]['record']['raw'], record['raw'])
            spool.db.close()


    def test_ack_counts_bytes_only_in_confirmed_prefix(self):
        # 中文原文用位元組計量；確認第一筆後，剩餘大小與原文完全一致。
        with tempfile.TemporaryDirectory() as root:
            spool = Spool(root, dict(DEFAULTS, min_free_gib=.00001, batch_max_bytes=600))
            for n in range(10): spool.emit(dict(event(number=n), note='測試原文'))
            spool.close()
            queries = []; spool.db.set_trace_callback(queries.append); spool.acknowledge(1)
            self.assertTrue(all('WHERE seq<=' in q for q in queries if 'sum(' in q))
            size = spool.db.execute('SELECT sum(length(cast(payload AS BLOB))) FROM items').fetchone()[0]
            self.assertEqual(spool.bytes, size); spool.db.close()

    def test_warmup_budget_and_failed_snapshot_priority(self):
        # 五百商品的初始化窗口可預先計算，失敗快照不得變成低優先例行任務。
        value = config(); value['market_settings'] = {'binance-futures': dict(symbols=[f'T{n}USDT' for n in range(501)], channels=['depthSnapshot','openInterest'])}
        with tempfile.TemporaryDirectory() as root:
            scheduler = Schedule(Path(root)/'s.sqlite', value)
            row = next(r for r in scheduler.capacity_summary() if r['channel']=='depthSnapshot')
            self.assertEqual((row['initial_per_minute'], row['warming_budget_windows']), (12,42))
            with scheduler.db: scheduler.db.execute("UPDATE jobs SET due=0 WHERE channel='depthSnapshot'")
            job = scheduler.claim('a', lambda m,s,c: c=='depthSnapshot'); scheduler.finish('a',job,False)
            self.assertEqual(scheduler.db.execute('SELECT priority FROM jobs WHERE id=?',(job['id'],)).fetchone()[0],1)
            self.assertEqual(scheduler.db.execute('SELECT count(*) FROM progress').fetchone()[0],0)
            scheduler.close()

    def test_501_symbols_two_dispatch_cycles(self):
        # 實際派送兩輪五百零一商品，驗證例行與初始化預算分開且不飢餓。
        from collections import Counter
        value = config(); value['market_settings'] = {'binance-futures': dict(symbols=[f'T{n}USDT' for n in range(501)], channels=['depthSnapshot','openInterest'])}
        with tempfile.TemporaryDirectory() as root:
            scheduler = Schedule(Path(root)/'s.sqlite', value); clock = [1000000.0]
            with scheduler.db: scheduler.db.execute('UPDATE jobs SET due=?',(clock[0],))
            with patch.object(scheduler,'now',side_effect=lambda:clock[0]):
                for cycle in range(2):
                    counts = Counter(); clock[0] = 1000000.0 + cycle*61
                    while True:
                        job = scheduler.claim('a')
                        if not job: break
                        counts[job['channel']] += 1; scheduler.finish('a',job,True)
                    self.assertEqual(counts['openInterest'],501)
                    self.assertEqual(counts['depthSnapshot'],12)
                    regular = scheduler.db.execute("SELECT sum(weight) FROM usage WHERE scope='rest:binance-futures' AND regular=1").fetchone()[0]
                    self.assertLessEqual(regular,840)
            scheduler.close()

    def test_expired_lease_still_updates_ip_cooldown(self):
        # 舊請求的 429 仍影響同出口；不得用它完成另一個 worker 的新租約。
        with tempfile.TemporaryDirectory() as root:
            scheduler = Schedule(Path(root)/'s.sqlite', config())
            job = scheduler.claim('a')
            with scheduler.db: scheduler.db.execute("UPDATE jobs SET owner='b',request_id='new' WHERE id=?",(job['id'],))
            scheduler.finish('a',job,False,cooldown=30)
            self.assertIsNone(scheduler.claim('c', lambda market, symbol, channel: market == job['market']))
            self.assertEqual(scheduler.db.execute('SELECT owner FROM jobs WHERE id=?',(job['id'],)).fetchone()[0],'b')
            self.assertEqual(scheduler.db.execute('SELECT count(*) FROM progress').fetchone()[0],0)
            scheduler.close()




class ScheduleAsyncTests(unittest.IsolatedAsyncioTestCase):
    """同步配額鎖等待不得凍結收訊事件迴圈。"""
    async def test_transient_route_failure_is_worker_local(self):
        # 拒絕連線不撤銷共用路由證據；只有原生來源探測失敗才更新共用診斷。
        from unittest.mock import AsyncMock
        target = SimpleNamespace(route_cooldowns={},schedule=SimpleNamespace(call=AsyncMock()))
        group = dict(id='g')
        await Worker.route_failed(target,group,'url',ConnectionError('refused'),0)
        target.schedule.call.assert_not_awaited()
        self.assertIn(('g','url'),target.route_cooldowns)
        await Worker.route_failed(target,group,'url',TimeoutError('route_probe_no_matching_data'),0)
        target.schedule.call.assert_awaited_once_with('route_result',group,'url',False)

    async def test_slow_database_call_does_not_block_loop(self):
        # 背景資料庫操作等待期間，事件迴圈仍可執行心跳。
        with tempfile.TemporaryDirectory() as root:
            scheduler = Schedule(Path(root)/'s.sqlite', config())
            with patch.object(scheduler, 'capacity', side_effect=lambda _: time.sleep(.15)):
                task = asyncio.create_task(scheduler.call('capacity','binance-futures'))
                started = time.monotonic(); await asyncio.sleep(.02)
                self.assertLess(time.monotonic()-started,.1); self.assertFalse(task.done()); await task
            scheduler.close()
