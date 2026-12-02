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
Exporter = importlib.import_module("01_collector.storage.channel_export").Exporter
from common.raw_reader import read_records
export_channels = importlib.import_module("01_collector.storage.raw").export_channels
worker_module = importlib.import_module("01_collector.runtime.worker")
Worker = worker_module.Worker


class RepairTests(unittest.TestCase):
    """整組收訊與新 session 寬限期避免冷門商品造成連鎖重連。"""
    setUp = fixtures.MergeTests.setUp
    tearDown = fixtures.MergeTests.tearDown

    def test_backlog_trend_does_not_mix_stale_samples_or_worker_restarts(self):
        # 預估時間僅適用於同一程序的正成長區間，積壓下降時仍顯示負成長率。
        monitor = self.monitor()
        limit = monitor.options['spool_max_bytes']
        sample = dict(started=1, updated=100, enqueued=100, ack=90, pending_bytes=limit-1000)
        self.assertEqual(monitor.delivery_rate('a', sample, 100), {})
        sample.update(updated=102, enqueued=140, ack=110, pending_bytes=limit-800)
        self.assertEqual(monitor.delivery_rate('a', sample, 102),
                         dict(enqueued_per_s=20, ack_per_s=10, pending_bytes_per_s=100, seconds_to_limit=8))
        sample.update(updated=104, ack=140, pending_bytes=limit-1200)
        self.assertIsNone(monitor.delivery_rate('a', sample, 104)['seconds_to_limit'])
        self.assertEqual(monitor.delivery_rate('a', dict(sample, started=105, updated=106), 106), {})
        self.assertEqual(monitor.delivery_rate('a', dict(sample, started=105, updated=107), 999), {})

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

    def test_quiet_symbol_does_not_restart_active_group(self):
        # GRT 沒有新成交時，同組 SOL 持續收訊就不應重連。
        monitor = self.monitor()
        for now in (1000, 1010, 1020):
            states = {'a': self.state(now, now), 'b': self.state(now, now-1)}
            with patch.object(monitor_module.time, 'time', return_value=now): commands, _ = monitor.repairs(['a', 'b'], states)
            self.assertEqual(commands, {'a': [], 'b': []})

    def test_stall_requires_peer_progress_and_is_session_bound(self):
        # 持續停滯加三筆以上跨路進度才下指令；恢復或換線後指令失效。
        monitor = self.monitor()
        for now, count in ((1000, 10), (1006, 15)):
            states = {'a': self.state(now, 900), 'b': self.state(now, now, count)}
            with patch.object(monitor_module.time, 'time', return_value=now): commands, _ = monitor.repairs(['a', 'b'], states)
        command = commands['a'][0]; group = next(iter(monitor.groups.values()))
        target = SimpleNamespace(repair={group['id']: command}, stats=states['a']['feeds'])
        with patch.object(worker_module.time, 'time', return_value=1006): self.assertFalse(Worker.repair_due(target, group, 'new'))
        target.repair[group['id']] = command
        for value in target.stats.values(): value['last_data_us'] = 1006000000
        with patch.object(worker_module.time, 'time', return_value=1006): self.assertFalse(Worker.repair_due(target, group, 's'))
        with patch.object(monitor_module.time, 'time', return_value=1007): self.assertEqual(monitor.repairs(['a', 'b'], states)[0]['a'], [])

    def test_stale_control_and_new_session_do_not_trigger_repair(self):
        # 過期狀態及新連線不參與落後判定，避免延遲回報觸發新一輪修復。
        monitor = self.monitor(); states = {'a': self.state(900, 800), 'b': self.state(1000, 1000)}
        with patch.object(monitor_module.time, 'time', return_value=1000): self.assertEqual(monitor.repairs(['a', 'b'], states)[0]['a'], [])
        state = self.state(1000, 0)
        for value in state['feeds'].values(): value['session_started_us'] = 999000000
        states['a'] = state
        with patch.object(monitor_module.time, 'time', return_value=1000): self.assertEqual(monitor.repairs(['a', 'b'], states)[0]['a'], [])

    def test_strict_preflight_identifies_unsupported_sources(self):
        # 明確列出不可能通過的來源；共同成交不能掩蓋 ticker 的未驗證狀態。
        self.config['market_settings'] = {'binance-futures': dict(symbols=['BTCUSDT'], channels=['trade', 'ticker'])}
        monitor = Monitor(self.store, self.config)
        self.assertEqual(monitor.blockers, {'binance-futures/BTCUSDT/ticker': 'no_reliable_native_identity'})
        self.assertFalse(monitor.verify('c', ['a', 'b'], time.time()-20)[0])

    def test_stopped_report_keeps_missing_required_sources(self):
        # 停止狀態不能掩蓋整段採集沒有取得必要來源的事實。
        monitor = self.monitor(); monitor.health([]); report = monitor.stopped()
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

    def test_retired_worker_health_is_removed(self):
        # 長期換代不累積完整舊健康快照或舊連線標記，合併序號仍保留。
        monitor = self.monitor(); monitor.status('a', self.state(time.time(), time.time()))
        send(self.store, 'a', [event('depth@0ms',1)]); monitor.health(['a']); monitor.forget('a')
        self.assertNotIn('a',monitor.states())
        self.assertEqual(self.store.db.execute("SELECT count(*) FROM markers WHERE worker='a'").fetchone()[0],0)
        self.assertEqual(self.store.db.execute("SELECT count(*) FROM markers WHERE worker='__merged__'").fetchone()[0],1)

    def test_duplicate_ipc_handshake_is_retryable(self):
        # 暫時重疊的舊 socket 不得結束 worker，真正身分不符仍拒絕。
        with self.assertRaises(ConnectionError): Worker.check_welcome(dict(error='duplicate connection',retry=True))
        with self.assertRaises(ValueError): Worker.check_welcome(dict(error='identity mismatch'))
        self.assertIsNone(Worker.check_welcome(dict(accepted=True)))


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

    def test_csv_crash_and_compressed_replay(self):
        # 寫完 CSV 尚未提交游標時中止，下次截回並重播，壓縮後結果仍一致。
        compress_ready = importlib.import_module("01_collector.storage.archive.retention").compress_ready
        started = 1704067199000000
        target = self.root / 'export'
        send(self.store, 'a', [event(local=started)])
        self.store.seal(); self.manifest(started)
        self.assertEqual(Exporter(self.root, target).run()['rows'], 1)
        # 一個新日期與一筆舊日期遲到資料同批；同時測試新檔回滾與舊 gzip 截斷。
        send(self.store, 'a', [event(number=2, local=started+2000000), event(number=3, local=started)], 2)
        self.store.seal(); self.manifest(started)
        with patch.object(Exporter, 'commit', side_effect=OSError('crash before cursor')):
            with self.assertRaises(OSError): Exporter(self.root, target).run()
        compress_ready(self.root)
        self.assertFalse(list((self.root/'raw').rglob('*.jsonl')))
        self.assertEqual(Exporter(self.root, target).run()['seq'], 3)
        out = self.root/'replay'; export_channels(self.root, out)
        for path in target.rglob('*.csv.gz'):
            plain = out/self.root.name/'channels'/path.relative_to(target).with_suffix('')
            self.assertEqual(gzip.decompress(path.read_bytes()), plain.read_bytes())
        with patch.object(Path, 'rglob', side_effect=AssertionError('historical scan')):
            self.assertEqual(Exporter(self.root, target).run()['seq'], 3)

    def test_live_export_and_exclusive_target(self):
        # 已落盤但未封段的資料留給下次；空目錄以外、其他寫入者及其他批次必須拒絕。
        started = 1704067199000000
        self.manifest(started)
        path = self.root / 'manifest.json'
        manifest = json.loads(path.read_text())
        manifest.update(status='running')
        path.write_text(json.dumps(manifest))
        target = self.root / 'export'
        send(self.store, 'a', [event(local=started)])
        self.assertEqual(Exporter(self.root, target).run()['seq'], 0)
        self.store.seal()
        self.assertEqual(Exporter(self.root, target).run()['seq'], 1)
        with (target / '.export.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            with self.assertRaises(BlockingIOError): Exporter(self.root, target).run()
        manifest['started_us'] += 1
        path.write_text(json.dumps(manifest))
        with self.assertRaises(ValueError): Exporter(self.root, target).run()
        other = self.root / 'old'; other.mkdir()
        file = other / 'trade.csv'; file.write_text('existing')
        with self.assertRaises(FileExistsError): Exporter(self.root, other).run()
        self.assertEqual(file.read_text(), 'existing')

    def test_daily_partitions_late_delivery_and_incremental_csv(self):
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
        target = self.root/'daily-csv'
        for day, count in zip(days, (2, 3)):
            self.assertEqual(Exporter(self.root, target, day).run()['rows'], count)
        send(self.store, 'a', [event(number=4, local=midnight-3)], 4)
        self.store.seal()
        self.manifest(midnight-1)
        for _ in range(2):
            self.assertEqual(Exporter(self.root, target, days[0]).run()['rows'], 4)
        self.assertEqual(Exporter(self.root, target).run()['rows'], 4)
        self.assertEqual(Exporter(self.root, target, days[1]).run()['rows'], 4)
        for day, seqs in zip(days, ([1, 3, 4], [2])):
            csv_path = target/'binance-futures'/'BTCUSDT'/day/'trade.csv.gz'
            with gzip.open(csv_path, 'rt', newline='') as handle:
                self.assertEqual([int(row['capture_seq']) for row in csv.DictReader(handle)], seqs)
        self.assertEqual(len(list((target/'binance-futures').rglob('trade.csv.gz'))), 2)

    def test_portable_daily_jsonl_flat_backup_and_late_records(self):
        # 舊版平面檔可混合日期，攜帶版輸出逐行保留原文，重跑不覆寫舊成果。
        export = importlib.import_module('01_collector.storage.raw').export_day_jsonl
        day = '2023-12-31'
        midnight = 1704067200000000
        send(self.store, 'a', [event(number=i, local=t) for i, t in
                               enumerate((midnight-1, midnight, midnight-2), 1)])
        self.store.seal()
        self.manifest(midnight-1)
        parts = sorted((self.root/'raw').rglob('*.jsonl'), key=lambda path: path.name)
        lines = [p.read_bytes() for p in parts]
        backup = self.root/'backup'
        (backup/'raw').mkdir(parents=True)
        (backup/'raw'/'000000000001_legacy.jsonl').write_bytes(b''.join(lines))
        (backup/'manifest.json').write_bytes((self.root/'manifest.json').read_bytes())
        for i, root in enumerate((self.root, backup)):
            target = self.root/f'portable-{i}'
            result = export(root, target, day)
            self.assertEqual(result['rows'], 2)
            self.assertEqual(gzip.decompress(Path(result['path']).read_bytes()), lines[0]+lines[2])
            with self.assertRaises(FileExistsError):
                export(root, target, day)
            csv_root = self.root/f'csv-{i}'
            self.assertEqual(Exporter(root, csv_root, day).run()['rows'], 2)
            self.assertEqual(Exporter(root, csv_root).run()['rows'], 3)
        paths = list((self.root/'csv-0').rglob('*.csv.gz'))
        for path in paths:
            other = self.root/'csv-1'/path.relative_to(self.root/'csv-0')
            self.assertEqual(gzip.decompress(path.read_bytes()), gzip.decompress(other.read_bytes()))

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
        started = 1704067199000000
        send(self.store, 'a', [event(local=started)])
        self.store.seal(); self.manifest(started)
        backup = self.root / 'backup'
        shutil.copytree(self.root / 'raw', backup / 'raw')
        shutil.copy2(self.root / 'manifest.json', backup / 'manifest.json')
        target = self.root / 'csv'
        self.assertEqual(Exporter(backup, target).run()['rows'], 1)
        path = backup / 'manifest.json'
        manifest = json.loads(path.read_text())
        manifest['raw_records'] += 1
        path.write_text(json.dumps(manifest))
        with self.assertRaisesRegex(ValueError, 'truncated'):
            Exporter(backup, target).run()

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

    def test_coverage_current_active_sessions(self):
        # 兩路有收訊與同一原文已落盤分開計時，替換 session 後不得沿用舊證據。
        monitor = Monitor(self.store, self.config)
        name = 'binance-futures/BTCUSDT/trade'; now = time.time()
        feed = dict(exchange='binance-futures', symbol='BTCUSDT', channel='trade')
        peers = ['a', 'b']; states = {}
        for peer in peers:
            states[peer] = dict(reported_at=now, feeds={name: dict(session=peer, connected=True,
                                subscribed=True, first_data_us=int(now*1e6))})
            send(self.store, peer, [dict(event(number=n), session=peer) for n in range(3)])
        self.assertEqual(monitor.coverage_state(feed, peers, {'a':states['a']}, now)['state'], 'single_path')
        matched = monitor.coverage_state(feed, peers, states, now)
        self.assertEqual(matched['state'], 'matched')
        monitor.coverage[name] = matched
        states['a']['feeds'][name]['session'] = 'different'
        self.assertEqual(monitor.coverage_state(feed, peers, states, now)['state'], 'awaiting_match')
        states['b']['reported_at'] = 0
        self.assertEqual(monitor.coverage_state(feed, peers, states, now)['paths'], 1)


class OfflineRecoveryTests(unittest.TestCase):
    """以同版主管的提交游標重播凍結副本，原始證據須完整保留。"""
    def frozen_batch(self, root):
        # 模擬 A 已提交首筆但未收到 ACK，B 另有一份重複行情及一筆新行情。
        image = 'sha256:fixture'
        value = config()
        store = fixtures.MergeStore(root, value)
        events = [event(number=n) for n in (1, 2, 3)]
        send(store, 'a', events[:1]); store.close()
        fixtures.atomic_json(root / 'manifest.json', dict(config=value, identity=fixtures.identity(value, image)))
        fixtures.atomic_json(root / '_state/config.json', value)
        fixtures.atomic_json(root / '_state/supervisor.json', dict(active=['a', 'b'], candidate=None, retiring=None))
        (root / '.collector.lock').touch()
        for worker, records in [('a', events[:2]), ('b', events[1:])]:
            spool = Spool(root / '_spool' / worker, value['redundancy'])
            for record in records:
                spool.emit(record)
            spool.close(); spool.db.close()
        return image

    def test_copy_recovery_matches_cursors_and_preserves_evidence(self):
        # 離線補交可重試；同一行情只落盤一次，來源的 spool 與既有 JSONL 保留。
        module = importlib.import_module('01_collector.ops.recover_spool_copy')
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / 'snapshot'; target = Path(directory) / 'recovered'
            image = self.frozen_batch(source)
            stamp = module.snapshot_stamp(source)
            report = module.recover_copy(source, target, image)
            self.assertEqual(report['raw_records'], 3)
            self.assertEqual([v['committed'] for v in report['workers'].values()], [2, 2])
            self.assertEqual(module.recover_copy(source, target, image)['raw_records'], 3)
            self.assertEqual(len(list(read_records(source))), 1)
            self.assertEqual(len(list(read_records(target))), 3)
            self.assertEqual(stamp, module.snapshot_stamp(source))
            with self.assertRaisesRegex(ValueError, 'overlap'):
                module.recover_copy(source, source, image)
            with self.assertRaisesRegex(ValueError, 'must match'):
                module.recover_copy(source, target, 'sha256:different')

    def test_offline_recovery_rejects_incomplete_spool(self):
        # 宣告已持久化的尾端若不存在，停止並保留副本，避免產出成功報告。
        module = importlib.import_module('01_collector.ops.recover_spool_copy')
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / 'snapshot'; target = Path(directory) / 'recovered'
            image = self.frozen_batch(source)
            with sqlite3.connect(source / '_spool/b/spool.sqlite') as db:
                db.execute('DELETE FROM items WHERE seq=2')
            with self.assertRaisesRegex(ValueError, 'ended at 1, expected 2'):
                module.recover_copy(source, target, image)
            self.assertFalse((target / 'spool-recovery.json').exists())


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
                        spool.pending_packet(); statements.clear(); spool.acknowledge(2)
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
            self.assertEqual([r['seq'] for r in spool.pending()], [1])
            spool.acknowledge(1)
            spool.close(); spool.db.close()
            restored = Spool(root, options)
            self.assertEqual((restored.ack, restored.written), (1, 2))
            self.assertEqual(restored.pending()[0]['record']['raw'], record['raw'])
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
            self.assertEqual(spool.pending()[0]['record']['raw'], record['raw'])
            spool.db.close()

    def test_encoded_batch_wire_format_and_byte_limit(self):
        # 非 ASCII、跳脫與二進位封裝須與舊版接收端相容，切批不遺失序號。
        module = importlib.import_module('01_collector.storage.delivery')
        with tempfile.TemporaryDirectory() as root:
            opts = dict(DEFAULTS, min_free_gib=.00001)
            spool = Spool(root, opts)
            records = [dict(event(), note='原文\n"\\'), dict(event(), encoding='base64', raw='YWJj')]
            for record in records: spool.emit(record)
            spool.close()
            native = [dict(seq=n, record=dict(r, delivery_sequence=n)) for n, r in enumerate(records, 1)]
            expected = module.stable_json(dict(type='batch', batch=native)).encode()
            self.assertEqual(spool.pending_packet(), expected)
            opts['batch_max_bytes'] = len(expected) - 1
            self.assertEqual(spool.pending(), native[:1])
            spool.acknowledge(1)
            self.assertEqual(spool.pending(), native[1:])
            spool.acknowledge(2); self.assertEqual(spool.pending_packet(), b'')
            spool.db.close()

    def test_ack_counts_bytes_only_in_confirmed_prefix(self):
        # 中文原文用位元組計量；確認第一筆後，剩餘大小與原文完全一致。
        with tempfile.TemporaryDirectory() as root:
            spool = Spool(root, dict(DEFAULTS, min_free_gib=.00001, batch_max_bytes=600))
            for n in range(10): spool.emit(dict(event(number=n), note='測試原文'))
            spool.close(); self.assertLess(len(spool.pending()), 10)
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


class DeliveryIsolationTests(unittest.IsolatedAsyncioTestCase):
    """慢速日誌、退役積壓和取消程序不能佔用其他副本的持久化權限。"""
    async def asyncSetUp(self):
        # 每個案例使用獨立主管、真實 SQLite 與 JSONL；無須連接交易所。
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.value = config()
        runtime = fixtures.LocalRuntime(self.root, self.value)
        self.supervisor = importlib.import_module('01_collector.runtime.supervisor').Supervisor(self.root, self.value, runtime)

    async def asyncTearDown(self):
        # 確認測試交易已結束後才關閉資料庫與移除輸出。
        self.supervisor.schedule.close()
        self.supervisor.store.close()
        self.temp.cleanup()

    async def test_slow_notice_writer_does_not_delay_durable_ack(self):
        # 刻意阻擋告警輸出；這段期間另一條行情仍須落盤並回覆 ACK。
        store = self.supervisor.store
        with store.db: store.notice('fixture_slow_log', worker='test')
        entered = threading.Event(); release = threading.Event(); stop = asyncio.Event()
        def slow_log(rows):
            # 日誌執行緒在測試發出放行訊號之前保持等待。
            entered.set(); release.wait(5)
        with patch.object(store, 'print_notices', slow_log):
            task = asyncio.create_task(self.supervisor.publish_notices(stop))
            try:
                self.assertTrue(await asyncio.to_thread(entered.wait, 2))
                ack = await asyncio.wait_for(self.supervisor.locked(send, store, 'live', [event()]), 2)
                self.assertEqual(ack, 1)
                self.assertEqual(store.db.execute('SELECT written FROM output').fetchone()[0], 1)
                self.assertEqual(len(store.pending_notices()), 1)
            finally:
                stop.set(); release.set(); await task
        self.assertEqual(store.pending_notices(), [])

    async def test_cancel_keeps_commit_lock_until_background_writer_exits(self):
        # 已開始的背景交易無法由協程取消；後來的寫入必須等它離開。
        entered = threading.Event(); release = threading.Event(); next_entered = threading.Event()
        def slow_write():
            # 使用兩個跨執行緒訊號驗證持鎖邊界，不依賴磁碟延遲。
            entered.set(); release.wait(5)
        task = asyncio.create_task(self.supervisor.locked(slow_write))
        self.assertTrue(await asyncio.to_thread(entered.wait, 2))
        task.cancel()
        later = asyncio.create_task(self.supervisor.locked(next_entered.set))
        try:
            self.assertFalse(await asyncio.to_thread(next_entered.wait, .05))
        finally:
            release.set()
        with self.assertRaises(asyncio.CancelledError): await task
        await asyncio.wait_for(later, 2)

    async def test_retired_spool_releases_commit_lock_between_batches(self):
        # 退役副本以小批次重播，中間可正常提交活躍副本，最後才清理舊 spool。
        supervisor = self.supervisor
        supervisor.options['batch_max_bytes'] = 1
        root = supervisor.paths['spool'] / 'retired'
        spool = Spool(root, supervisor.options)
        for n in (1, 2, 3): spool.emit(event(number=n))
        spool.close(); spool.db.close()
        self.assertFalse(await supervisor.locked(supervisor.recover_spool_batch, 'retired'))
        self.assertEqual(supervisor.store.cursor('retired'), 1)
        self.assertTrue(root.is_dir())
        self.assertEqual(await supervisor.locked(send, supervisor.store, 'live', [event(number=4)]), 1)
        while not await supervisor.locked(supervisor.recover_spool_batch, 'retired'):
            pass
        self.assertEqual(supervisor.store.cursor('retired'), 3)
        self.assertFalse(root.exists())
        self.assertFalse(supervisor.recovery_dbs)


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
