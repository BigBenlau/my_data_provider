"""在獨立測試目錄驗證取樣、停收席位、原文錯誤、每日歸檔與 OKX 成交比對。"""
from contextlib import closing
import gzip
from importlib import import_module
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]/'tests'))
from test_channel_archive import old
from test_continuous_archive import cohorts, merge, read, seal, trade
from raw_history.audit.check import audit, changes, pairs
from raw_history.audit.evidence import init_trades
from raw_history.audit.inputs import health_reports
from raw_history.lib.inventory import scan
from raw_history.lib.report import summarize


def okx(channel, tid, amount, count=None, market='okex'):
    # 舊版聚合成交與正式逐筆成交使用相同原生欄位，僅舊側有 count。
    symbol = 'BTC-USDT' if market == 'okex' else 'BTC-USDT-SWAP'
    value = dict(instId=symbol, tradeId=str(tid), ts='1000', side='buy', px='3', sz=str(amount))
    if count is not None:
        value['count'] = str(count)
    payload = dict(arg=dict(channel=channel, instId=symbol), data=[value])
    return dict(kind='ws', exchange=market, symbol=symbol, channel=channel, local_timestamp=1000100+tid,
                raw=json.dumps(payload))


class AuditTest(unittest.TestCase):
    def setUp(self):
        # 不接觸採集中的任何檔案。
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name).resolve()

    def plain(self, name, family, parts, status='stopped'):
        # 每段用首筆序號命名，可在兩段間留出斷點。
        root = self.root/name/family
        (root/'raw').mkdir(parents=True)
        manifest = dict(run_id=name, schema_version=3, status=status, config=old.config(family),
                        raw_records=sum(len(p) for p in parts.values()) if status == 'stopped' else None)
        old.atomic_json(root/'manifest.json', manifest)
        for first, rows in parts.items():
            data = b''.join(json.dumps(dict(r, seq=i)).encode()+b'\n' for i,r in enumerate(rows,first))
            (root/'raw'/f'{first:020}.jsonl.gz').write_bytes(gzip.compress(data))
        return root

    def run_audit(self, limit=0, scope='all', report=None):
        # 同一盤點可重複核對，固定最後可讀的正式 seq。
        report = report or summarize(self.root, scan(self.root, sample=True))
        with closing(sqlite3.connect(':memory:')) as db:
            init_trades(db)
            return audit(report, ['binance','okx'], limit, scope, db)

    def test_aggregate_single_partial_and_conflicting_volume(self):
        # 兩次相同的逐筆不能重複加總。舊有未知筆數、缺部分成員與總量不符分開報告。
        self.plain('old', 'okx', {1:[okx('trades',102,'.3',2),okx('trades',103,4,1),okx('trades',105,6,2),
                                      okx('trades',107,20,2),okx('trades',109,5)]})
        self.plain('new', 'okx', {1:[okx('trades-all',i,x) for i,x in
                                      [(101,'.1'),(102,'.2'),(102,'.2'),(103,4),(104,5),(106,10),(107,11)]]})
        data = self.run_audit()
        self.assertEqual(data['issues'],0)
        self.assertEqual(data['okx_trades']['okex/BTC-USDT']['outcomes'],
                         dict(matched_aggregate=1,matched_single=1,partial_details=1,content_mismatch=1,unknown_count=1))

    def test_mapper_would_double_volume(self):
        # 以現行 02 重現風險，日後若 mapper 改為跨粒度解決衝突，應重審離線合併方案。
        mapper = import_module('02_normalize_tardis.mappers.okx').Mapper
        for market in ('okex','okex-swap'):
            with closing(sqlite3.connect(':memory:')) as db:
                target = mapper(db)
                rows = [okx('trades',102,3,2,market),okx('trades-all',101,1,market=market),
                        okx('trades-all',102,2,market=market)]
                amounts = [r['amount'] for row in rows for kind,r in target.consume(row) if kind == 'trades']
                self.assertEqual((len(amounts),sum(amounts),target.issues['trade_id_conflict']),(3,6,1))

    def test_unfinished_raw_partial_and_bad_gzip_rollback(self):
        # 不將損毀段中已解出的 OKX 成交帶進報告，保留其後可讀原文和 .part。
        root = self.plain('old','okx',{1:[okx('trades',102,'3',2)],3:[okx('trades',103,4,1)]},'running')
        (root/'raw/open.jsonl.part').write_bytes(b'incomplete')
        path = sorted((root/'raw').glob('*.gz'))[0]
        path.write_bytes(path.read_bytes()[:-2])
        with self.assertLogs('market-data','WARNING'):
            result = self.run_audit(scope='unfinalized')
        run = result['runs'][0]
        self.assertEqual((run['partial'],run['issues'],run['sections']['all']['rows']),(1,1,1))
        self.assertEqual(result['okx_trades']['okex/BTC-USDT']['trades'],1)
        self.assertTrue((root/'raw/open.jsonl.part').exists())

    def test_sample_excludes_unread_middle_and_checks_chain(self):
        # 抽樣中間的未讀段不列入斷點，全量模式才會發現真實的 seq 跳號及深度前序不符。
        depth = lambda n: old.event('depth@0ms',n,local=100+n)
        self.plain('old','binance',{1:[depth(1)],2:[depth(3)],4:[depth(4)]},'storage_blocked')
        with self.assertLogs('market-data','WARNING'):
            short, full = self.run_audit(limit=1), self.run_audit()
        self.assertEqual((short['issues'],short['chain_alerts']),(0,0))
        self.assertEqual((full['issues'],full['chain_alerts']),(1,1))

    def test_retained_workers_only_and_sha(self):
        # 只驗證停收的 A，保留範圍之前已回收的序號不算遺失；活躍的 B 不開檔。
        batch = self.root/'new/binance'
        batch.parent.mkdir()
        cohorts.attach(batch, self.root/'merged/binance', old.config())
        path = seal(batch,'A',[trade(1)],first=42,stopped=True)
        seal(batch,'B',[trade(2)],first=21)
        with self.assertLogs('market-data','WARNING'):
            inventory = summarize(self.root,scan(self.root))
        result = self.run_audit(scope='workers',report=inventory)
        self.assertEqual((result['issues'],len(result['runs'])),(0,1))
        self.assertEqual(result['runs'][0]['expected_first'],42)
        receipt = path.with_suffix('.ready')
        correct = read(receipt)
        receipt.write_text(json.dumps(dict(correct,cohort_id='other-day')))
        mismatch = self.run_audit(scope='workers',report=inventory)
        self.assertEqual(mismatch['runs'][0]['sections']['all']['rows'],0)
        self.assertIn('worker receipt mismatch',mismatch['runs'][0]['examples'][0])
        receipt.write_text(json.dumps(correct))
        path.write_bytes(path.read_bytes().replace(b'100.000001',b'100.000002'))
        bad = self.run_audit(scope='workers',report=inventory)
        self.assertEqual((bad['issues'],bad['runs'][0]['sections']['all']['rows']),(1,0))
        self.assertIn('SHA-256',bad['runs'][0]['examples'][0])

    def test_freeze_catalog_and_reject_changed_identity(self):
        # 盤點後即使在線歸檔繼續寫，驗證上限也不可移動。變更 run_id 必須拒讀。
        batch, live = self.root/'new/binance', self.root/'merged/binance'
        batch.parent.mkdir()
        cohorts.attach(batch,live,old.config())
        for slot in ('A','B'):
            seal(batch,slot,[trade(1)])
        merge.merge_once(live)
        inventory = summarize(self.root,scan(self.root, sample=True))
        for slot in ('A','B'):
            seal(batch,slot,[trade(2,2)],first=2)
        merge.merge_once(live)
        self.assertEqual(read(live/'_state/verified.json')['seq'],2)
        self.assertEqual(self.run_audit(report=inventory)['runs'][0]['sections']['all']['rows'],1)
        old.atomic_json(live/'manifest.json',dict(read(live/'manifest.json'),run_id='other'))
        self.assertEqual(self.run_audit(report=inventory)['issues'],1)

    def test_compare_first_and_preserved_independently(self):
        # 第一代和新批重疊，第二代自身卻有空檔。不得因共用前綴遮蔽第一代。
        def entry(name, layout, first, last, **extra):
            # 僅提供樣本中實際讀到的路徑。
            feeds = dict(a=dict(first_us=first,last_us=last))
            return dict(exchange='binance', layout=layout, path=name, configured=['a','b'], issues=0,
                        sections=dict(all=dict(feeds=feeds)), **extra)
        before = entry('first','channel',1,30)
        saved = entry('saved','continuous',1,10,partial_inheritance=True)
        fresh = entry('fresh','continuous',20,50,independent=True)
        results = list(pairs([before,saved,fresh]))
        self.assertEqual({r['left']:r['distance_us'] for r in results},{'first':-10,'saved':10})
        self.assertEqual(results[0]['common_not_observed_both'],['b'])

    def test_published_gap_time_is_not_snapshot_time(self):
        # 第一代即使已引用也應可追原告警。缺少欄位和空物件不可混淆。
        root = self.plain('first', 'okx', {1:[okx('trades-all',1,1)]})
        (root/'_state').mkdir()
        state = root/'_state/archive-health.json'
        ref = dict(root=str(self.root),runs=[dict(path=str(root),run_id='first',exchange='okx',layout='channel',
                                                  through_seq=1)])
        self.assertIsNone(next(health_reports(ref,['okx']))['merged_sequence_gaps'])
        old.atomic_json(state,dict(updated=20,verified_through_seq=8,merged_sequence_gaps={}))
        row, = health_reports(ref,['okx'])
        self.assertEqual((row['inventory_seq'],row['reported_seq'],row['merged_sequence_gaps']),(1,8,{}))
        old.atomic_json(state,dict(updated=21,verified_through_seq=9,
                                   merged_sequence_gaps={'a':dict(pending=0,uncovered=5)}))
        self.assertEqual(next(health_reports(ref,['okx']))['merged_sequence_gaps']['a']['uncovered'],5)

    def test_settings_compare_uses_alias_and_old_configuration(self):
        # 可在沒有原檔的另一部電腦重做，沒有被新批設定覆蓋的舊版頻道仍可辨別。
        old = dict(path='raw/old/okx',raw_files=1,exchange='okx',
                   market_settings={'okex':dict(symbols=['BTC'],channels=['trades','books'])})
        live = dict(old,path='raw/physical/okx',layout='continuous',through_seq=9,aliases=['raw/merged/okx'],
                    market_settings={'okex':dict(symbols=['BTC','GRT'],channels=['trades-all','books'])})
        row, _ = changes(dict(root='raw',runs=[old,live]),['okx'])
        self.assertEqual((row['count'],row['shared'],len(row['new']),row['old']),(2,1,3,['okex/BTC/trades']))

    def test_okx_decimal_total_does_not_round(self):
        # 相差一個最小小數位，即使超過 Decimal 預設有效位數，仍必須列入內容差異。
        size = '1.00000000000000000000000000001'
        self.plain('old', 'okx', {1:[okx('trades',2,size,2)]})
        self.plain('new', 'okx', {1:[okx('trades-all',1,'1'),okx('trades-all',2,'0.00000000000000000000000000002')]})
        result = self.run_audit()['okx_trades']['okex/BTC-USDT']
        self.assertEqual(result['outcomes'],{'content_mismatch':1})
