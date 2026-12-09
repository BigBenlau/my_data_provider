"""雙副本框架的固定事件、崩潰邊界、配額與交接驗收。"""
import asyncio
from contextlib import closing
import gzip
import importlib
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import time
import unittest
from unittest.mock import AsyncMock, patch
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common import atomic_json

adapter = importlib.import_module("01_collector.runtime.network.transport").adapter
group_config = importlib.import_module("01_collector.runtime.redundancy").group_config
identity = importlib.import_module("01_collector.runtime.redundancy").identity
DEFAULTS = importlib.import_module("01_collector.runtime.redundancy").DEFAULTS
configured_feeds = importlib.import_module("01_collector.runtime.redundancy").configured_feeds
feed_groups = importlib.import_module("01_collector.runtime.redundancy").feed_groups
Spool = importlib.import_module("01_collector.storage.delivery").Spool
MergeStore = importlib.import_module("01_collector.storage.delivery").MergeStore
atoms = importlib.import_module("01_collector.runtime.replicas.replica_protocol").atoms
classify_group = importlib.import_module("01_collector.runtime.replicas.replica_protocol").classify_group
subscription = importlib.import_module("01_collector.runtime.replicas.replica_protocol").subscription
Monitor = importlib.import_module("01_collector.runtime.replicas.replica_monitor").Monitor
Schedule = importlib.import_module("01_collector.runtime.network.rest_schedule").Schedule
from common.raw_reader import read_records
StorageError = importlib.import_module("01_collector.storage.raw").StorageError


def config(family='binance'):
    # 縮小固定測試的商品集合，不接觸使用者設定或既有輸出。
    value = group_config(family)
    for market, settings in value['market_settings'].items(): settings['symbols'] = [settings['symbols'][0]]
    value['redundancy'].update(min_free_gib=.00001, flush_seconds=.01, heartbeat_seconds=.2, drain_timeout=2)
    return value


def event(channel='trade', number=1, market='binance-futures', local=None):
    # 建立精確字串價量與原生序號，時間與接收時間可獨立調整。
    payload = dict(e='trade', s='BTCUSDT', t=number, p='100.000001', q='2', T=1000 + number, E=1000 + number, m=False)
    if channel.startswith('depth'):
        payload = dict(e='depthUpdate', s='BTCUSDT', E=1000 + number, T=1000 + number,
                       U=number, u=number, pu=number - 1, b=[['99', '2']], a=[['101', '3']])
    if channel == 'ticker': payload = dict(e='24hrTicker', s='BTCUSDT', E=number, c='100')
    return dict(kind='ws', exchange=market, symbol='BTCUSDT', channel=channel, time_unit='ms', session='s',
                local_timestamp=local or time.time_ns() // 1000, raw=json.dumps({'stream': 'btcusdt@' + channel, 'data': payload}))


def pending(spool):
    # 只檢查 SQLite 已落盤而尚待封段的原文。
    return [dict(seq=n,record=json.loads(row)) for n,row in spool.db.execute('SELECT seq,payload FROM items ORDER BY seq')]


def send(store, worker, records, start=1):
    # 輸入序號屬於 worker；每筆行情原生 ID 另行保存，不混用兩者。
    merge = importlib.import_module('01_collector.storage.segments.merge')
    store.db.executescript(merge.SCHEMA)
    store.ingest_ordered([(worker,dict(r,delivery_sequence=n)) for n,r in enumerate(records,start)])
    return store.cursor(worker)


class MergeTests(unittest.TestCase):
    """確認事件身分、遲到資料、批次及可恢復提交。"""
    def setUp(self):
        # 每個測試以獨立本地磁碟資料庫驗證真正的提交與重啟。
        self.temp = tempfile.TemporaryDirectory(); self.root = Path(self.temp.name)
        self.config = config(); self.store = MergeStore(self.root, self.config)

    def tearDown(self):
        # 先釋放 SQLite 與檔案，再清理測試暫存。
        if self.store: self.store.close()
        self.temp.cleanup()

    def test_copies_retransmit_and_late_new_events(self):
        # ACK 遺失時重送不增列；較晚到的不同原生事件仍保存。
        a = event(number=2); send(self.store, 'a', [a]); send(self.store, 'b', [a])
        self.assertEqual(send(self.store, 'a', [a]), 1)
        send(self.store, 'b', [event(number=1)], 2)
        self.assertEqual(self.store.db.execute('SELECT written FROM output').fetchone()[0], 2)
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM outbox').fetchone()[0], 0)

    def test_conflicting_price_is_retained_and_blocks_handover(self):
        # 相同強身分不同內容不能覆寫或丟棄，持久保存衝突證據。
        original = event(); changed = dict(original, raw=original['raw'].replace('100.000001', '100.000002'))
        send(self.store, 'a', [original]); send(self.store, 'b', [changed])
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM seen').fetchone()[0], 2)
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM conflicts').fetchone()[0], 1)

    def test_weak_occurrences_do_not_collapse_equal_values(self):
        # 無原生強身分時跨路亦不能證明重複，寧可保留四筆並註記歧義。
        item = event('ticker'); send(self.store, 'a', [item, item]); send(self.store, 'b', [item, item])
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM seen').fetchone()[0], 4)
        send(self.store, 'b', [dict(item, local_timestamp=item['local_timestamp'] + 6000000)], 3)
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM seen').fetchone()[0], 5)

    def test_partial_batch_overlap_preserves_new_trade(self):
        # Bybit 同 seq 內多成交及兩批部分重疊，只消除逐筆 i 相同事件。
        base = dict(kind='ws', exchange='bybit', symbol='BTCUSDT', channel='publicTrade', session='s', local_timestamp=1000000)
        rows = [dict(i=str(n), s='BTCUSDT', p='100', v='1', seq=1) for n in range(3)]
        left = dict(base, raw=json.dumps(dict(topic='publicTrade.BTCUSDT', type='snapshot', data=rows[:2])))
        right = dict(base, raw=json.dumps(dict(topic='publicTrade.BTCUSDT', type='snapshot', data=rows[1:])))
        send(self.store, 'a', [left]); send(self.store, 'b', [right]); self.store.seal()
        records = [json.loads(line) for p in (self.root / 'raw').rglob('*.jsonl') for line in p.read_text().splitlines()]
        self.assertEqual(len(records), 3)
        self.assertTrue(all(len(json.loads(r['raw'])['data']) == 1 and r['batch_split_version'] == 1 for r in records))

    def test_restart_between_index_commit_and_jsonl_commit(self):
        # 索引已提交但 JSONL 失敗時不得 ACK；重啟重寫 outbox 後才確認。
        with patch.object(self.store, 'flush', side_effect=OSError('disk failure')):
            with self.assertRaises(StorageError): send(self.store, 'a', [event()])
        self.store.db.close(); self.store = MergeStore(self.root, self.config)
        self.assertEqual(send(self.store, 'a', [event()]), 1)
        self.assertEqual(self.store.db.execute('SELECT written FROM output').fetchone()[0], 1)

    def test_uncommitted_tail_removed_on_recovery(self):
        # JSONL fsync 後資料庫提交失敗的尾端，重播時只能出現一次。
        send(self.store, 'a', [event()])
        path, offset = self.store.db.execute('SELECT path,offset FROM output').fetchone()
        with (self.root / path).open('ab') as handle: handle.write(b'{"seq":999}\n')
        self.store.db.close(); self.store = MergeStore(self.root, self.config)
        send(self.store, 'a', [event(number=2)], 2); self.store.seal()
        records = [json.loads(line) for p in (self.root / 'raw').rglob('*.jsonl') for line in p.read_text().splitlines()]
        self.assertEqual([r['seq'] for r in records], [1, 2])

    def test_gap_covered_by_peer_and_uncovered_gap(self):
        # 另一副本的完整 pu 鏈可證明覆蓋；較大的終點本身不足以證明。
        send(self.store, 'a', [event('depth@0ms', 1), event('depth@0ms', 3)])
        send(self.store, 'b', [event('depth@0ms', n) for n in (1, 2, 3)])
        monitor = Monitor(self.store, self.config); self.assertEqual(monitor.resolve_gaps(), [])
        self.assertEqual(self.store.db.execute('SELECT resolved FROM gaps').fetchone()[0], 1)
        send(self.store, 'a', [event('depth@0ms', 6)], 3)
        with self.store.db: self.store.db.execute('UPDATE gaps SET created=0 WHERE resolved=0')
        self.assertEqual(monitor.resolve_gaps(), ['binance-futures/BTCUSDT/depth@0ms'])

    def test_late_fork_covers_merged_gap(self):
        # A 的缺口已超時，B 晚到的兩條分支中只有 100→115→130 能接通。
        def depth(last, previous):
            # 原生前序與更新範圍可獨立於 worker 的交付次序。
            record = event('depth@0ms', last)
            payload = json.loads(record['raw'])
            payload['data'].update(pu=previous, U=previous+1)
            return dict(record, raw=json.dumps(payload))

        with closing(MergeStore(self.root/'live', self.config, continuous=True)) as store:
            send(store, 'A', [depth(100, 99), depth(130, 115)])
            with store.db:
                store.db.execute('UPDATE gaps SET created=0')
            monitor = Monitor(store, self.config)
            feed = 'binance-futures/BTCUSDT/depth@0ms'
            self.assertEqual(monitor.resolve_gaps(), [feed])
            self.assertEqual([name for _, name in monitor.snapshot_requests()], [feed])
            send(store, 'B', [depth(110, 100), depth(115, 100)])
            monitor.resolve_gaps()
            self.assertEqual(store.db.execute(
                "SELECT resolved FROM gaps WHERE worker='__merged__' AND start_u=100 AND end_u=130"
            ).fetchall(), [(1,)])
            self.assertEqual(monitor.snapshot_requests(), [])

    def test_sequence_proof_requires_a_connected_path(self):
        # 同終點有多個版本時任一有效鏈都可使用，其他商品、快照與孤立端點不能搭橋。
        futures = 'binance-futures/BTCUSDT/depth@0ms'
        spot = 'binance/BTCUSDT/depth@100ms'
        rows = [(futures, 110, 100, 101, 0), (futures, 115, 100, 101, 0),
                (futures, 120, 114, 101, 0), (futures, 125, 115, 101, 1),
                (futures, 130, 120, 101, 0), (futures, 130, 125, 101, 0),
                (futures, 135, 111, 101, 0), (futures, 135, 110, 101, 0),
                (futures, 140, None, 101, 0), (futures.replace('BTC', 'ETH'), 120, 115, 116, 0),
                (spot, 105, None, 101, 0), (spot, 110, None, 104, 0), (spot, 130, None, 112, 0)]
        with self.store.db:
            self.store.db.executemany('INSERT INTO edges(feed,u,previous,first,reset) VALUES(?,?,?,?,?)', rows)
        monitor = Monitor(self.store, self.config)
        self.assertEqual(monitor.chain(futures, 100, 130), 115)
        self.assertEqual(monitor.chain(futures, 100, 140), 135)
        self.assertEqual(monitor.chain(spot, 100, 130), 110)

    def test_upgrade_rechecks_retained_gaps_once(self):
        # 模擬舊版已通報並移出待查清單的缺口，重開後只重查仍有終點證據者。
        feed = 'binance-futures/BTCUSDT/depth@0ms'
        for continuous in (True, False):
            root = self.root/str(continuous)
            with self.subTest(continuous=continuous), closing(MergeStore(root, self.config, continuous=continuous)) as store:
                db = store.db
                with db:
                    db.executemany('INSERT INTO edges VALUES(?,?,?,?,NULL,0)',
                                   [(1, feed, 110, 100), (2, feed, 115, 100)])
                    table = 'main.edges' if continuous else 'archive.edges'
                    db.executemany(f'INSERT INTO {table} VALUES(?,?,?,?,NULL,0)',
                                   [(3, feed, 130, 115), (4, feed, 150, 145)])
                    db.executemany("INSERT INTO gaps VALUES('__merged__',?,100,?,0,2)",
                                   [(feed, end) for end in (130, 150, 160)])
                    db.execute('DELETE FROM dirty_gaps')
                monitor = Monitor(store, self.config)
                with patch.object(monitor, 'chain', wraps=monitor.chain) as check:
                    monitor.resolve_gaps()
                    self.assertEqual(check.call_count, 2)
                rows = db.execute('SELECT end_u,resolved FROM gaps ORDER BY end_u').fetchall()
                self.assertEqual(rows, [(130, 1), (150, 2), (160, 2)])
            with closing(MergeStore(root, self.config, continuous=continuous)) as reopened:
                monitor = Monitor(reopened, self.config)
                with patch.object(monitor, 'chain', wraps=monitor.chain) as check:
                    monitor.resolve_gaps()
                    check.assert_not_called()

    def manifest(self, started):
        # 建立 reader 所需的封存資訊，不替實際資料完整性背書。
        count = self.store.db.execute('SELECT written FROM output').fetchone()[0]
        atomic_json(self.root / 'manifest.json', dict(schema_version=3, status='stopped', raw_records=count,
                    config=self.config, started_us=started, run_id=self.root.name))


class SpoolTests(unittest.TestCase):
    """確認 worker 暫存只在持久 ACK 後清理。"""
    def test_durable_resend_then_cleanup(self):
        # 模擬 worker 程序重建，保留原序號；確認後不留下 payload 資料集。
        with tempfile.TemporaryDirectory() as root:
            options = dict(DEFAULTS, min_free_gib=.00001, flush_seconds=.001)
            spool = Spool(root, options); spool.emit(event()); spool.close(); spool.db.close()
            spool = Spool(root, options)
            self.assertEqual(pending(spool)[0]['seq'], 1)
            with self.assertRaises(ValueError): spool.acknowledge(2)
            spool.acknowledge(1); self.assertEqual(pending(spool), [])
            spool.emit(event(number=2)); spool.close()
            self.assertEqual(pending(spool)[0]['seq'], 2); spool.db.close()

    def test_capacity_and_disk_failure_stop(self):
        # 容量不足或寫入錯誤不得假 ACK 或清掉舊資料。
        with tempfile.TemporaryDirectory() as root:
            spool = Spool(root, dict(DEFAULTS, min_free_gib=.00001, spool_max_bytes=1))
            spool.emit(event())
            with self.assertRaisesRegex(StorageError, 'unacknowledged spool exceeds capacity:.*limit_bytes=1'): spool.close()
            self.assertEqual(spool.ack, 0); spool.db.close()

    def test_memory_limit_preserves_last_admitted_sequence(self):
        # 記憶體額度不足時，未入列的資料不能出現在交付游標或待寫入位元組中。
        with tempfile.TemporaryDirectory() as root:
            spool = Spool(root, dict(DEFAULTS, min_free_gib=.00001, memory_queue_bytes=1))
            with self.assertRaisesRegex(StorageError, 'spool memory byte limit exceeded:.*limit_bytes=1'):
                spool.emit(event())
            self.assertEqual((spool.seq, spool.queued_bytes), (0, 0))
            spool.close(); spool.db.close()


class AdapterTests(unittest.TestCase):
    """五家協議分開驗證 ACK、心跳、身分及序號重置。"""
    def test_asset_groups_across_markets_and_channels(self):
        # 逐市場核對原生商品歸屬，包含 Upbit 反向報價、衍生品及容易誤判的名稱。
        products = {
            'binance': ('BTCUSDT', 'ETHUSDT', 'ETHFIUSDT', 'SOLUSDT'),
            'bybit': ('BTCUSDT', 'ETHBTC', 'BTCDOMUSDT', 'SOLUSDT'),
            'okx': ('BTC-USDT', 'ETH-USDT', 'ETHFI-USDT', 'SOL-BTC'),
            'coinbase': ('BTC-USD', 'ETH-USD', 'ETHFI-USD', 'SOL-BTC'),
            'upbit': ('KRW-BTC', 'BTC-ETH', 'KRW-ETHFI', 'BTC-SOL'),
        }
        for family, symbols in products.items():
            cfg = group_config(family)
            for market, settings in cfg['market_settings'].items():
                suffix = '-SWAP' if market == 'okex-swap' else ''
                settings['symbols'] = [s + suffix for s in reversed(symbols)]
            groups = feed_groups(cfg)
            self.assertEqual(len({g['id'] for g in groups}), len(groups))
            for group in groups:
                market, channel, bucket, index = group['id'].split('/')
                suffix = '-SWAP' if market == 'okex-swap' else ''
                expected = {'BTC': symbols[:1], 'ETH': symbols[1:2], 'others': symbols[2:], 'market': symbols, 'all': symbols}
                if market=='binance-futures' and channel=='bookTicker':
                    expected['others'] = symbols[1:]
                self.assertEqual(set(group['lookup']), {s + suffix for s in expected[bucket]})
                self.assertEqual(index, '0')
            # 每個設定的 WS 來源恰好訂閱一次，所有 worker 都得到相同的佈局。
            planned = [(f['exchange'], f['channel'], f['symbol']) for g in groups for f in g['feeds']]
            feeds = [(f['exchange'], f['channel'], f['symbol']) for f in configured_feeds(cfg)]
            self.assertCountEqual(planned, feeds)
            for settings in cfg['market_settings'].values():
                settings['symbols'].reverse()
            self.assertEqual(feed_groups(cfg), groups)

    def test_other_group_capacity_and_new_products(self):
        # 同時檢查設定容量及 Bybit 現貨上限，新增商品仍受每組上限限制。
        cfg = group_config('bybit')
        settings = cfg['market_settings']['bybit-spot']
        settings.update(channels=['publicTrade'], symbols=['BTCUSDT', 'ETHUSDT', 'BTCXYZ'])
        settings['base_assets'] = {'BTCXYZ': 'BTC'}
        settings['symbols'] += [f'ALT{i:02}USDT' for i in range(21)]
        for size, expected in [(100, [10, 10, 4]), (7, [7, 7, 7, 3])]:
            cfg['redundancy']['group_size'] = size
            groups = [g for g in feed_groups(cfg) if g['id'].startswith('bybit-spot/')]
            self.assertEqual([len(g['feeds']) for g in groups if '/all/' in g['id']], expected)
            self.assertCountEqual([s for g in groups for s in g['lookup']], settings['symbols'])

    def test_ack_and_control_by_exchange(self):
        # 各自訂閱格式與 ACK 判斷不可互相借用。
        acks = {'binance': {'result': None, 'id': 1}, 'bybit': {'op': 'subscribe', 'success': True},
                'okx': {'event': 'subscribe', 'arg': {'channel': 'trades-all', 'instId': 'BTC-USDT'}},
                'coinbase': {'type': 'subscriptions', 'channels': [{'name': 'matches', 'product_ids': ['BTC-USD']}]}}
        for family in ('binance', 'bybit', 'okx', 'coinbase', 'upbit'):
            groups = feed_groups(config(family)); self.assertTrue(all(subscription(g) for g in groups))
            if family == 'upbit': self.assertFalse(adapter('upbit').requires_ack); continue
            matches = [g for g in groups if classify_group(g, acks[family])[0] == 'ack']
            self.assertTrue(matches, family)
            self.assertEqual(classify_group(groups[0], {'op': 'pong'})[0], 'control')

    def test_target_channels_match_fixed_capture(self):
        # 舊資料裡的其他頻道不可進入新訂閱清單。
        self.assertEqual(set(group_config('upbit')['market_settings']['upbit']['channels']), {'trade','orderbook'})
        self.assertIn('trades-all',group_config('okx')['market_settings']['okex']['channels'])

    def test_okx_market_wide_liquidations(self):
        # 一個主管副本只訂閱一次 SWAP，混合封包只保留選定商品並標記每條連線首包。
        from types import SimpleNamespace
        from unittest.mock import Mock
        from aiohttp import WSMsgType
        module = importlib.import_module('01_collector.runtime.worker')
        worker = module.Worker.__new__(module.Worker)
        worker.generation, worker.spool, worker.event = 'test', Mock(), Mock()
        worker.first_market_us = None
        groups = [g for g in feed_groups(group_config('okx')) if g['feeds'][0]['channel'] == 'liquidation-orders']
        self.assertEqual(len(groups), 1)
        group = groups[0]
        worker.stats = {module.key(f):dict(last_data_us=None, received=0) for f in group['feeds']}
        arg = dict(channel='liquidation-orders', instType='SWAP')
        self.assertEqual(subscription(group)['args'], [arg])
        self.assertEqual(classify_group(group, dict(arg=arg, event='subscribe')), ('ack', group['feeds']))
        other = dict(instId='UNSELECTED-USDT-SWAP', details=[])
        targets = [dict(instId=f['symbol'], details=[dict(bkPx='3', sz='2', ts='1', side='sell')])
                   for f in group['feeds']]
        for session, data, expected in [('A',[other],0), ('A',[other,*targets],len(targets)), ('B',[targets[0]],1)]:
            msg = SimpleNamespace(type=WSMsgType.TEXT, data=json.dumps(dict(arg=arg, data=data)))
            self.assertEqual(worker.message(msg, group, 'fixture', session), expected)
        records = [call.args[0] for call in worker.spool.emit.call_args_list]
        self.assertEqual([r['symbol'] for r in records[:-1]], [v['instId'] for v in targets])
        for record in records:
            self.assertNotIn('UNSELECTED', record['raw'])
            self.assertEqual(len(atoms(record)), 1)
            self.assertEqual(bool(record.get('initial_channel_message')), record['session'] == 'B')

    def test_native_identity_and_resets(self):
        # seq 重置依各自 adapter 判斷，不把 Bybit u 當成 Binance pu。
        okx = adapter('okex').replica_identity('books', {'seqId': 1, 'prevSeqId': -1, 'ts': '5'}, {'action': 'snapshot'})
        bybit = adapter('bybit').replica_identity('orderbook.50', {'u': 1, 'seq': 2}, {'type': 'delta', 'cts': 3})
        self.assertTrue(okx[2]['reset']); self.assertTrue(bybit[2]['reset']); self.assertIsNone(bybit[2]['previous'])
        self.assertTrue(adapter('upbit').replica_identity('trade', {'sequential_id': 42, 'type': 'trade'}, {})[1])
        self.assertFalse(adapter('coinbase').replica_identity('level2_batch', {'type': 'l2update', 'time': 't'}, {})[1])

    def test_runtime_identity_excludes_worker_id(self):
        # A/B 共用設定及程式版本，設定不同時不得接續同一批次。
        value = config()
        self.assertEqual(identity(value), identity(dict(value)))
        other = dict(value, rest_timeout=value['rest_timeout']+1)
        self.assertNotEqual(identity(other), identity(value))

    def test_connection_rate_limit_is_shared_between_workers(self):
        # OKX 的每秒上限跨市場與副本共用，不能只限制五分鐘總量。
        value = config('okx')
        with tempfile.TemporaryDirectory() as root:
            a = Schedule(Path(root) / 's.sqlite', value); b = Schedule(Path(root) / 's.sqlite', value)
            self.assertTrue(a.connection('okex')); self.assertTrue(b.connection('okex-swap'))
            self.assertFalse(a.connection('okex')); a.close(); b.close()

    def test_periodic_snapshot_same_update_id_is_not_same_event(self):
        # Bybit level1 三秒重發可以沿用 u，發布時間不同不能去重掉原生快照。
        rule = adapter('bybit').replica_identity
        data = {'u': 7, 'seq': 10, 'b': [['99', '2']], 'a': [['101', '1']]}
        first = rule('orderbook.1', data, {'type': 'snapshot', 'cts': 5, 'ts': 1000})
        later = rule('orderbook.1', data, {'type': 'snapshot', 'cts': 5, 'ts': 4000})
        self.assertNotEqual(first[0], later[0]); self.assertTrue(first[1])
        self.assertFalse(rule('orderbook.1', data, {'type': 'snapshot'})[1])


class CapacityTests(unittest.TestCase):
    """大量商品、共享租約及限流視窗不得隨 worker 更換重置。"""
    def test_two_full_cycles_of_501_symbols_keep_budget_partitions(self):
        # 實際模擬兩輪五百零一個 OI 派送，初始化快照不得擠掉例行容量。
        value = config(); value['market_settings'] = {'binance-futures': dict(symbols=[f'T{i}USDT' for i in range(501)], channels=['depthSnapshot', 'openInterest'])}
        with tempfile.TemporaryDirectory() as root:
            scheduler = Schedule(Path(root) / 's.sqlite', value)
            with scheduler.db: scheduler.db.execute('UPDATE jobs SET due=0')
            for now in (1000, 1061):
                channels = []; jobs = []
                with patch.object(scheduler, 'now', return_value=now):
                    for index in range(2000):
                        owner = 'a' if index % 2 else 'b'; job = scheduler.claim(owner)
                        if not job: break
                        channels.append(job['channel']); jobs.append(job['id'])
                        scheduler.finish(owner, job, True)
                self.assertEqual(channels.count('openInterest'), 501)
                self.assertEqual(channels.count('depthSnapshot'), 12)
                self.assertEqual(len(jobs), len(set(jobs)))
                usage = dict(scheduler.db.execute('SELECT regular,sum(weight) FROM usage WHERE scope=? GROUP BY regular', ('rest:binance-futures',)))
                self.assertLessEqual(usage.get(1, 0), 840); self.assertLessEqual(usage.get(0, 0), 240)
            scheduler.close()

    def test_500_symbols_capacity_and_persistent_leases(self):
        # 五百商品均勻分期；OI 與深度總權重不超過七成例行容量。
        value = config(); value['market_settings'] = {'binance-futures': dict(symbols=[f'T{i}USDT' for i in range(501)], channels=['depthSnapshot', 'openInterest'])}
        value['snapshot_interval'] = 300
        with tempfile.TemporaryDirectory() as root:
            a = Schedule(Path(root) / 'schedule.sqlite', value); b = Schedule(Path(root) / 'schedule.sqlite', value)
            oi = a.interval('binance-futures', 'openInterest'); depth = a.interval('binance-futures', 'depthSnapshot')
            summary = {r['channel']: r for r in a.capacity_summary()}
            self.assertEqual(summary['openInterest']['symbols'], 501)
            self.assertEqual(summary['openInterest']['interval'], oi)
            self.assertLessEqual(501 * 60 / oi + 501 * 20 * 60 / depth, 1200 * .7)
            self.assertEqual(a.db.execute('SELECT count(*) FROM jobs').fetchone()[0], 1003)
            first = a.claim('a'); second = b.claim('b'); self.assertNotEqual(first['id'], second['id'])
            a.finish('a', first, False, cooldown=30)
            self.assertIsNone(b.claim('b')); a.close(); b.close()

    def test_default_snapshot_runs_on_start_and_each_uncovered_gap(self):
        # 預設快照成功後停止週期請求，缺口和租約期間的新缺口均可喚醒該商品。
        value = config()
        value['market_settings'] = {'binance': dict(symbols=['BTCUSDT'], channels=['depthSnapshot'])}
        ready = lambda market, symbol, channel: channel == 'depthSnapshot'
        with tempfile.TemporaryDirectory() as root:
            scheduler = Schedule(Path(root) / 'schedule.sqlite', value)
            self.addCleanup(scheduler.close)
            first = scheduler.claim('a', ready)
            self.assertIsNone(first['interval'])
            scheduler.finish('a', first, True)
            with patch.object(scheduler, 'now', return_value=scheduler.now() + 3600):
                self.assertIsNone(scheduler.claim('a', ready))
                scheduler.request_snapshot('binance', 'BTCUSDT')
                second = scheduler.claim('b', ready)
                scheduler.request_snapshot('binance', 'BTCUSDT')
                scheduler.finish('b', second, True)
                third = scheduler.claim('a', ready)
                self.assertNotEqual(second['request_id'], third['request_id'])
                scheduler.finish('a', third, True)
                self.assertIsNone(scheduler.claim('a', ready))

    def test_raw_request_windows_and_header_reset(self):
        # 除權重外也限制請求次數；新分鐘回報不得沿用上一分鐘的 used。
        value = config(); value['market_settings'] = {'binance': dict(symbols=['BTCUSDT'], channels=['depthSnapshot'])}
        with tempfile.TemporaryDirectory() as root:
            scheduler = Schedule(Path(root) / 's.sqlite', value)
            scheduler.metadata('binance', {'symbols': [{'symbol': 'BTCUSDT'}], 'rateLimits': [
                dict(rateLimitType='REQUEST_WEIGHT', interval='MINUTE', intervalNum=1, limit=6000),
                dict(rateLimitType='RAW_REQUESTS', interval='SECOND', intervalNum=1, limit=1)]})
            self.assertIsNone(scheduler.claim('a'))
            scheduler.close()


class HandoverTests(unittest.TestCase):
    """安全交接只能依目前 session 的實際共同資料。"""
    setUp = MergeTests.setUp
    tearDown = MergeTests.tearDown

    def test_both_sessions_reconnect_does_not_hide_gap(self):
        # 兩路都換 session 後仍以合併序號發現未覆蓋範圍。
        send(self.store, 'a', [event('depth@0ms', 1)])
        send(self.store, 'b', [event('depth@0ms', 1)])
        send(self.store, 'a', [dict(event('depth@0ms', 5), session='new')], 2)
        rows = self.store.db.execute('SELECT worker,start_u,end_u FROM gaps').fetchall()
        self.assertIn(('__merged__', 1, 5), rows)

    def test_merged_snapshot_mapping_after_worker_switch(self):
        # 第三版只用邏輯 session 與請求邊界，副本切換不清掉有效訂單簿。
        module = importlib.import_module('02_normalize_tardis.mappers.binance')
        db = sqlite3.connect(':memory:'); mapper = module.Mapper(db)
        first = dict(event('depth@0ms', 10, local=1100000), merged=True, session='merged')
        self.assertEqual(mapper.consume(first), [])
        snapshot = dict(kind='rest', exchange='binance-futures', symbol='BTCUSDT', channel='depthSnapshot',
                        session='merged', merged=True, local_timestamp=1200000, request_started_us=1000000,
                        generation=1, time_unit='ms', raw=json.dumps(dict(lastUpdateId=9, bids=[['99', '1']], asks=[['101', '1']])))
        rows = mapper.consume(snapshot); self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][1]['local_timestamp'], 1200000)
        self.assertEqual(rows[0][1]['bid_amount'], 2)
        self.assertEqual(mapper.consume(dict(event('depth@0ms', 12), session='merged', merged=True)), [])
        self.assertGreater(mapper.issues['sequence_gap'], 0); db.close()






class RuntimeTests(unittest.IsolatedAsyncioTestCase):
    """真正 Unix IPC、收訊與 supervisor 重啟的整合測試。"""


    async def test_rest_resources_follow_selected_channels(self):
        # 同一個 worker 入口應按實際訂閱配置 REST，包含 Binance 僅訂閱 WS 的情形。
        capture = importlib.import_module('01_collector.runtime.capture')
        for family, market, channels, polls in [('bybit', 'bybit', ['publicTrade'], 0),
                                               ('binance', 'binance-futures', ['trade'], 0),
                                               ('binance', 'binance-futures', ['trade', 'openInterest'], 2)]:
            with tempfile.TemporaryDirectory() as root:
                value = config(family)
                value['market_settings'] = {market: dict(symbols=['BTCUSDT'], channels=channels)}
                worker = capture.Capture(root, value, 'A')
                worker.folder = Path(root)/'workers/A'
                worker.folder.mkdir(parents=True)
                worker.run_id, worker.published_boundary = 'fixture', 0
                worker.seal_lock = asyncio.Lock()
                worker.stop.set()
                with patch.object(worker, 'rest_loop', new_callable=AsyncMock) as loop:
                    await worker.execute()
                    self.assertEqual(loop.call_count, polls)
                    self.assertEqual(worker.rest_http is not None, bool(polls))
                    self.assertTrue(worker.ws_http.closed)

    async def websocket(self, request):
        # 用五家不同原生格式回傳資料，第一條連線中斷時其他路仍接收。
        from aiohttp import web
        ws = web.WebSocketResponse(); await ws.prepare(request); await ws.receive_json()
        self.connections += 1; number = self.connections
        market = request.match_info['market']
        ack, payload = self.fixture(market, 1)
        if ack: await ws.send_json(ack)
        try:
            for n in range(1, 100):
                _, payload = self.fixture(market, n)
                await ws.send_json(payload)
                if number == 1 and n == 5: await ws.close(); break
                await asyncio.sleep(.03)
        except (ConnectionError, OSError): pass
        return ws

    def fixture(self, market, n):
        # 原生事件時間固定於事件 ID，讓副本真正代表同一個市場事件。
        if market == 'binance-futures': return {'result': None, 'id': 1}, json.loads(event(number=n)['raw'])
        if market == 'bybit': return {'op': 'subscribe', 'success': True}, dict(topic='publicTrade.BTCUSDT', data=[dict(i=str(n), s='BTCUSDT', p='100', v='1')])
        if market == 'okex':
            arg = dict(channel='trades-all', instId='BTC-USDT')
            return dict(event='subscribe', arg=arg), dict(arg=arg, data=[dict(tradeId=str(n), px='100', sz='1', ts=str(n))])
        if market == 'coinbase':
            return dict(type='subscriptions', channels=[dict(name='matches', product_ids=['BTC-USD'])]), dict(type='match', product_id='BTC-USD', trade_id=n, price='100', size='1')
        return None, dict(type='trade', code='KRW-BTC', sequential_id=n, trade_price=100, trade_volume=1, stream_type='REALTIME')

    def settings(self, market, port):
        # REST 從此測試排除，配額另有固定驗收；每市場仍走自己的訂閱及解析。
        family = {'binance-futures': 'binance', 'okex': 'okx'}.get(market, market)
        value = config(family)
        channel = {'bybit': 'publicTrade', 'okex': 'trades-all', 'coinbase': 'matches'}.get(market, 'trade')
        symbol = {'okex': 'BTC-USDT', 'coinbase': 'BTC-USD', 'upbit': 'KRW-BTC'}.get(market, 'BTCUSDT')
        value['market_settings'] = {market: dict(symbols=[symbol], channels=[channel])}; value['markets'] = [market]
        value['redundancy'].update(rotation_seconds=600, candidate_timeout=.1, verify_seconds=.01)
        feed = dict(exchange=market, symbol=symbol, channel=channel, time_unit='ms', urls=[f'http://127.0.0.1:{port}/{market}'])
        return value, feed

    async def start_fixture(self):
        # 使用系統分配的本機埠，不依賴任何外部交易所或帳戶。
        from aiohttp import web
        self.connections = 0; app = web.Application(); app.router.add_get('/{market}', self.websocket)
        runner = web.AppRunner(app); await runner.setup()
        site = web.TCPSite(runner, '127.0.0.1', 0); await site.start()
        return runner, site._server.sockets[0].getsockname()[1]




if __name__ == '__main__': unittest.main()
