"""驗證新線交接、滾動保留、歷史查重與跨盤重播。"""
from contextlib import ExitStack
import asyncio
import gzip
import importlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import AsyncMock, patch
from types import SimpleNamespace
import test_redundancy as f

retention = importlib.import_module('01_collector.storage.archive.retention')
rotation = importlib.import_module('01_collector.runtime.network.ws_rotation')
segments = importlib.import_module('common.segments')
norm = importlib.import_module('02_normalize_tardis.normalization')
transport = importlib.import_module('01_collector.runtime.network.transport')


class StorageTests(unittest.TestCase):
    setUp = f.MergeTests.setUp
    tearDown = f.MergeTests.tearDown
    manifest = f.MergeTests.manifest

    def value(self, sql):
        # 每個斷言直接讀取已提交的 SQLite 指標。
        return self.store.db.execute(sql).fetchone()[0]

    def test_native_publication_and_normalization(self):
        # 同價成交的外層時間變更須保留於 01，02 再依成交欄位決定輸出。
        base = dict(topic='publicTrade.BTCUSDT',ts=1000,data=[dict(i='x',p='1.00',v='2',T=777,S='Buy',s='BTCUSDT')])
        item = dict(f.event(),exchange='bybit',channel='publicTrade',raw=json.dumps(base))
        second = dict(item,raw=json.dumps(dict(base,ts=1001)))
        reordered = dict(item,raw=json.dumps(base,sort_keys=True,indent=2))
        f.send(self.store,'a',[item])
        f.send(self.store,'b',[reordered,second])
        self.assertEqual(self.value('SELECT count(*) FROM observations'),3)
        self.assertEqual(self.value('SELECT count(*) FROM conflicts'),1)
        self.store.seal()
        self.manifest(item['local_timestamp'])
        rows = list(f.read_records(self.root))
        self.assertEqual([json.loads(r['raw'])['ts'] for r in rows],[1000,1001])
        self.assertEqual(rows[1]['conflict_category'],'publication_timestamp_variant')
        mapper = importlib.import_module('02_normalize_tardis.mappers.bybit').Mapper(sqlite3.connect(':memory:'))
        published = [r for row in rows for r in mapper.consume(row)]
        self.assertEqual(len(published),1)

    def test_coinbase_summary_does_not_hide_price_conflict(self):
        # 只有開高低及成交量欄位的差異降為分鐘彙總，最佳買價有異仍逐筆告警。
        data = dict(type='ticker',product_id='BTC-USD',sequence=101,best_bid='10',
                    time='2026-11-28T12:00:00.123456Z',high_24h='10')
        item = dict(f.event(),exchange='coinbase',symbol='BTC-USD',channel='ticker',raw=json.dumps(data))
        with patch.object(self.store,'notice') as notice:
            f.send(self.store,'a',[item])
            f.send(self.store,'b',[dict(item,raw=json.dumps(dict(data,high_24h='11')))])
            f.send(self.store,'c',[dict(item,raw=json.dumps(dict(data,best_bid='9')))])
        conflicts = [v for v in notice.call_args_list if v.args[0]=='content_conflict']
        self.assertEqual(len(conflicts),1)
        self.assertIn('best_bid',conflicts[0].kwargs['changed_fields'])
        self.assertEqual(self.store.db.execute('SELECT category,total FROM variant_notice_counts').fetchall(),
                         [('rolling_statistics_notice',1)])
        self.assertEqual(self.store.sequence,3)

    def test_coinbase_ticker_variant_from_two_workers(self):
        # 兩份只差滾動成交量的原文必須留在 01，02 只發布相同序號的一檔一次。
        data = dict(type='ticker', product_id='BTC-USD', sequence=123, best_bid='5',
                    time='2026-11-28T12:00:00.123456Z', volume_24h='100')
        item = dict(f.event(), exchange='coinbase', symbol='BTC-USD', channel='ticker', raw=json.dumps(data))
        f.send(self.store, 'a', [item])
        second = dict(item, raw=json.dumps(dict(data, volume_24h='101')), local_timestamp=item['local_timestamp']+1)
        f.send(self.store, 'b', [second])
        self.store.seal()
        self.manifest(item['local_timestamp'])
        rows = list(f.read_records(self.root))
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[1]['conflict_category'], 'rolling_statistics_variant')
        self.assertEqual(self.store.db.execute('SELECT category,total FROM variant_notice_counts').fetchall(),
                         [('rolling_statistics_variant', 1)])
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        mapper = norm.mapper_for('coinbase')(db)
        published = [row for envelope in rows for _, row in mapper.consume(envelope)]
        self.assertEqual([r['local_timestamp'] for r in published], [item['local_timestamp']])
        self.assertEqual(mapper.issues['duplicate_coinbase_ticker_variants'], 1)

    def test_trade_publication_time_only_duplicates_survive_restart(self):
        # 兩市場各自去重，只有 E 不同時不另存原文，其他差異立即揭露兩側正式序號。
        original = [f.event(number=n, market=m) for m in ('binance', 'binance-futures') for n in (1, 2)]
        variants = []
        for record in original:
            data = json.loads(record['raw'])
            data['data']['E'] += 10
            variants.append(dict(record,raw=json.dumps(data)))
        changed = dict(original[0],raw=original[0]['raw'].replace('100.000001','101'))
        f.send(self.store,'A',original)
        with patch.object(self.store,'stage',side_effect=RuntimeError('rollback')):
            with self.assertRaisesRegex(RuntimeError,'rollback'):
                f.send(self.store,'B',variants+[changed])
        with self.assertLogs('market-data','WARNING') as logs:
            f.send(self.store,'B',variants+[changed])
        self.assertEqual(len(logs.records),1)
        for text in ('native_content_conflict','data.p','"previous_seq":1','"seq":5'):
            self.assertIn(text,logs.output[0])
        self.assertEqual(self.value('SELECT count(*) FROM conflicts'),1)
        self.assertEqual(self.value('SELECT written FROM output'),5)
        self.store.db.close()
        self.store = f.MergeStore(self.root,self.config,background_notices=True)
        f.send(self.store,'C',variants)
        self.assertEqual(self.store.pending_notices(),[])
        self.assertEqual(self.value('SELECT count(*) FROM variant_notice_counts'),0)
        self.assertEqual(self.value('SELECT written FROM output'),5)

    def test_exact_types_precision_and_sibling_overlap(self):
        # 任意巢狀欄位保留數字精度、型別及陣列順序，忽略同批其他成交。
        prefix = '{"topic":"publicTrade.BTCUSDT","ts":100,"data":['
        trade = '{"s":"BTCUSDT","i":"x","v":"1","p":"2","S":"Buy","T":50}'
        base = dict(f.event(),exchange='bybit',channel='publicTrade')
        def digest(items,extra=''):
            # 保留測試中的十進位字面值，避免測試本身經過 float。
            raw = prefix+','.join(items)+']'+extra+'}'
            return f.atoms(dict(base,raw=raw))[0]['digest']
        self.assertEqual(digest([trade]),digest([trade,trade.replace('"x"','"y"')]))
        values = ['',',"v":null',',"v":"1.1"',',"v":1.1',',"v":1.10000000000000000000001',',"v":[1,2]',',"v":[2,1]']
        self.assertEqual(len({digest([trade],v) for v in values}),len(values))
        self.assertEqual(digest([trade],',"v":1.10'),digest([trade],',"v":1.1'))

    def test_rollup_once_and_protected_evidence(self):
        # 模擬跨越 24 小時，已共同觀察、弱來源和事故明細分開計數。
        old = int((time.time()-86401)*1e6)
        trade = f.event(local=old)
        f.send(self.store,'a',[trade,f.event('ticker',local=old),f.event(number=9,local=old)])
        f.send(self.store,'b',[trade])
        with self.store.db:
            self.store.db.execute('INSERT INTO protected_seq VALUES(3)')
        for _ in range(2):
            self.store.archive.move(86400)
        self.assertEqual(self.value('SELECT sum(common) FROM hourly'),2)
        self.assertEqual(self.value('SELECT sum(unverified) FROM hourly'),1)
        self.assertEqual(self.value('SELECT sum(received) FROM hourly'),3)
        self.assertEqual(self.value('SELECT count(*) FROM observations'),1)
        f.send(self.store,'c',[dict(trade,local_timestamp=time.time_ns()//1000)])
        self.assertEqual(self.value('SELECT strong FROM observations WHERE seq=1'),-1)

    def test_hot_rollup_respects_batch_and_incident_ranges(self):
        # 多次接收同一事件時分批彙總，另一個來源即使有事故也不阻擋此來源。
        ts = int((time.time()-86410)*1e6)
        rec = f.event(local=ts)
        f.send(self.store,'a',[rec]*5 + [f.event('ticker',local=ts)])
        f.send(self.store,'b',[rec])
        db = self.store.db
        with db:
            db.execute('INSERT INTO handovers VALUES(?,?,NULL,?)',
                       (self.store.feed_key('binance-futures/BTCUSDT/ticker'),ts/1e6-1,'trial'))
        for remaining in (5,3,1):
            with db:
                self.assertEqual(self.store.evidence.summarize(time.time()-86400,2),2)
            self.assertEqual(self.value('SELECT count(*) FROM observations'),remaining)
        self.assertEqual(self.value('SELECT sum(common) FROM hourly'),6)
        self.assertEqual(self.value('SELECT count(*) FROM rolling'),0)

    def test_gap_rechecked_only_on_relevant_edge(self):
        # 跨越五秒期限只回報，無關來源及無交集的新邊均不重掃舊缺口。
        f.send(self.store,'a',[f.event('depth@0ms',1),f.event('depth@0ms',3)])
        monitor=f.Monitor(self.store,self.config)
        with patch.object(monitor,'chain',wraps=monitor.chain) as check:
            monitor.resolve_gaps()
            count=check.call_count
            self.assertGreater(count,0)
            f.send(self.store,'b',[f.event()])
            monitor.resolve_gaps()
            self.assertEqual(check.call_count,count)
            f.send(self.store,'b',[f.event('depth@0ms',2)],2)
            monitor.resolve_gaps()
            self.assertGreater(check.call_count,count)
            self.assertEqual(self.value('SELECT count(*) FROM gaps WHERE resolved<>1'),0)

    def test_five_adapters_repeatable_raw(self):
        # 五家同一份 A/B 輸入重播兩次，比對正式 JSONL 與各原生 channel CSV。
        fixed = 1704067200000000
        families = [('binance','binance-futures','trade','BTCUSDT'),('bybit','bybit','publicTrade','BTCUSDT'),
                    ('coinbase','coinbase','matches','BTC-USD'),('okx','okex','trades-all','BTC-USDT'),
                    ('upbit','upbit','trade','KRW-BTC')]
        for family,market,channel,symbol in families:
            _,native=f.RuntimeTests.fixture(self,market,42)
            record=dict(f.event(local=fixed),exchange=market,channel=channel,symbol=symbol,raw=json.dumps(native))
            result=[]
            for run in ('first','second'):
                root=self.root/family/run
                config=f.config(family)
                store=f.MergeStore(root,config)
                try:
                    f.send(store,'a',[record])
                    f.send(store,'b',[dict(record,session='peer',raw=json.dumps(native,sort_keys=True,indent=2))])
                finally:
                    store.close()
                f.atomic_json(root/'manifest.json',dict(schema_version=3,status='stopped',raw_records=1,
                              config=config,started_us=fixed,run_id="fixed"))
                result.append(list(f.read_records(root)))
            self.assertEqual(result[0],result[1],family)

    def test_handshake_cooldown_shared_after_restart(self):
        # A/B 共用持久握手限制，新程序也要遵守同一次 429 的期限。
        path=self.root/'schedule.sqlite'
        a=f.Schedule(path,f.config('upbit'))
        self.assertTrue(a.connection('upbit'))
        self.assertFalse(a.connection('upbit'))
        a.pause_ws(20)
        a.close()
        b=f.Schedule(path,f.config('upbit'))
        try:
            with patch.object(b,'now',return_value=time.time()+10):
                self.assertFalse(b.connection('upbit'))
            with patch.object(b,'now',return_value=time.time()+21):
                self.assertTrue(b.connection('upbit'))
        finally:
            b.close()
