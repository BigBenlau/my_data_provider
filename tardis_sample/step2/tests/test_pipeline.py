"""管線回歸測試：固定資料與本機伺服器驗證原始保存、三階段語義、異常恢復及日誌。"""
import asyncio
import base64
from collections import Counter
import csv
import fcntl
from functools import partial
import gzip
import hashlib
import importlib
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from common import ProtocolError, SCHEMAS, atomic_json, dec, utc
from common.protocol import validate
from common.raw_reader import read_records

transport = importlib.import_module('01_collector.runtime.network.transport')
cfg_module = importlib.import_module('01_collector.runtime.redundancy')
Collector = importlib.import_module("01_collector.collectors.binance").Collector
# 數字開頭的入口檔使用 importlib 載入，避免為測試另留重複入口。
collect_entry = importlib.import_module('01_collector.01_collect')
normalize_entry = importlib.import_module('02_normalize_tardis.mappers.binance')
replay = importlib.import_module('02_normalize_tardis.normalization').replay
compare_entry = importlib.import_module('03_compare.03_compare_tardis')
Mapper, compare = normalize_entry.Mapper, compare_entry.compare
process = partial(replay, Mapper)
Book, BookEngine, BookError = normalize_entry.Book, normalize_entry.BookEngine, normalize_entry.BookError

NOW=1792600000000000

async def wait_until(predicate):
    # 等待可觀察條件；由呼叫端的 wait_for 設定逾時，相容 Python 3.10。
    while not predicate():
        await asyncio.sleep(.01)

def snapshot(n=100):
    # 建立固定深度快照，讓序號接合與重播結果可重複。
    return {'lastUpdateId':n,'bids':[['100','2'],['90','4']],'asks':[['101','3'],['110','5']]}
def delta(u=101,pu=100,U=None):
    # 建立可控制 U/u/pu 的增量，涵蓋正常更新與缺口。
    return {'s':'BTCUSDT','U':u if U is None else U,'u':u,'pu':pu,'E':NOW//1000,'b':[['100','4']],'a':[]}
def event(ch,data,market='binance-futures',symbol='BTCUSDT',session='s',**extra):
    # 把固定 payload 包成與實際採集一致的 envelope。
    rest=ch in ('depthSnapshot','openInterest')
    return {'kind':'rest' if rest else 'ws','exchange':market,'symbol':symbol,'channel':ch,'session':session,
            'time_unit':'ms','local_timestamp':NOW,'raw':json.dumps(data if rest else {'stream':f'{symbol.lower()}@{ch}','data':data}),**extra}

class ConfigTests(unittest.TestCase):
    """ConfigTests 測試組：集中驗證對應模組的行為與失敗邊界。"""
    def test_36_feeds_from_metadata(self):
        # 確認 Binance 四商品共 36 條 WS，來源頻率與時間單位未被替換。
        c=cfg_module.group_config('binance');f=cfg_module.configured_feeds(c)
        self.assertEqual(len(f),36);self.assertEqual(len({(x['exchange'],x['symbol']) for x in f}),8)
        self.assertEqual({x['time_unit'] for x in f if x['exchange']=='binance'},{'us'})
        self.assertIn('depth@0ms',{x['channel'] for x in f});self.assertNotIn('aggTrade',{x['channel'] for x in f})
    def test_validate_bad_data(self):
        # 錯誤商品、非有限數值與非 JSON payload 不得被當成有效資料。
        for data in ({'symbol':'BTCUSDT','openInterest':'NaN'}, {'symbol':'ETHUSDT','openInterest':'2'}, '<html>'):
            with self.assertRaises(ProtocolError):validate(data,'openInterest','BTCUSDT')

class BookTests(unittest.TestCase):
    """BookTests 測試組：集中驗證對應模組的行為與失敗邊界。"""
    def test_spot_boundary_and_futures_pu(self):
        # 分別檢查 spot U/u 與 futures pu/u 接合、重複增量及序號缺口。
        for market in ('binance','binance-futures'):
            b=Book(market);self.assertIsNone(b.snapshot(snapshot(),NOW,'ms'))
            q=b.update(delta(),NOW,'ms');self.assertEqual(q['bid_amount'],dec(4))
            self.assertIsNone(b.update(delta(),NOW,'ms'))
            with self.assertRaises(BookError):b.update(delta(103,102),NOW,'ms')
    def test_spot_microseconds(self):
        # 確認 spot 微秒事件時間不會被再次乘上一千。
        b=Book('binance');b.snapshot(snapshot(),NOW,'ms');d=delta();d['E']=NOW+1
        self.assertEqual(b.update(d,NOW+2,'us')['timestamp'],NOW+1)
    def test_buffered_snapshot_and_deletion(self):
        # 確認快照前的 delta 會重播，且數量零會刪除價位。
        b=Book('binance-futures');b.update(delta(),NOW,'ms');b.snapshot(snapshot(),NOW,'ms')
        d=delta(102,101);d['b']=[['100','0']]
        self.assertEqual(b.update(d,NOW,'ms')['bid_price'],dec(90))
    def test_live_generation_swap_without_disconnect(self):
        # 候選快照接合完成才切換，更新期間保留有效舊 book。
        e=BookEngine('binance-futures');e.begin(1);e.update(delta(),NOW,'ms');self.assertIsNotNone(e.snapshot(snapshot(),NOW,'ms',1))
        original=e.current;e.begin(2);e.update(delta(102,101),NOW,'ms')
        self.assertIs(e.current,original)
        self.assertIsNotNone(e.snapshot(snapshot(101),NOW,'ms',2));self.assertIsNot(e.current,original)
        self.assertIsNone(e.pending);self.assertEqual(e.current.last,102)
    def test_bad_candidate_preserves_current(self):
        # 候選快照不相容時，已同步 book 不應一起失效。
        e=BookEngine('binance-futures');e.begin(1);e.snapshot(snapshot(),NOW,'ms',1);e.update(delta(),NOW,'ms')
        original=e.current;e.begin(2);e.update(delta(102,101),NOW,'ms')
        with self.assertRaises(BookError):e.snapshot(snapshot(20),NOW,'ms',2)
        self.assertIs(e.current,original)
    def test_bound_and_overflow(self):
        # 超出緩存與已知快照範圍必須明確報錯。
        b=Book('binance',limit=1);b.update(delta(),NOW,'ms')
        with self.assertRaises(BookError):b.update(delta(102),NOW,'ms')
        b=Book('binance');b.snapshot(snapshot(),NOW,'ms');d=delta();d['b']=[['100','0'],['90','0'],['80','1']]
        with self.assertRaises(BookError):b.update(d,NOW,'ms')

class MappingTests(unittest.TestCase):
    """MappingTests 測試組：集中驗證對應模組的行為與失敗邊界。"""
    def setUp(self):
        # 每個測試建立獨立 mapper 與記憶體資料庫，避免狀態互相污染。
        self.db=sqlite3.connect(':memory:');self.m=Mapper(self.db);self.addCleanup(self.db.close)
    def test_symbols_and_markets_dedup(self):
        # 交易 ID 去重必須以市場與商品區隔，不能跨市場誤刪。
        for market in ('binance','binance-futures'):
            for s in ('BTCUSDT','ETHUSDT'):
                d={'s':s,'t':123,'T':NOW//1000,'p':'100.1','q':'.01','m':True}
                r=event('trade',d,market,s);self.assertEqual(len(self.m.consume(r)),1)
                self.assertEqual(self.m.consume(r),[])
        self.assertEqual(self.m.issues['duplicate_trades'],4)
    def test_offbook_liquidation_and_ticker(self):
        # 驗證 off-book、清算 p/z、OI 合併及不變 ticker 的輸出規則。
        d={'s':'BTCUSDT','t':1,'T':NOW//1000,'p':'100','q':'2','m':False,'X':'ADL'}
        self.assertEqual(self.m.consume(event('trade',d)),[])
        d={'o':{'s':'BTCUSDT','T':NOW//1000,'S':'SELL','X':'FILLED','p':'90','ap':'95','q':'9','z':'3'}}
        row=self.m.consume(event('forceOrder',d))[0][1];self.assertEqual(row['amount'],dec(3));self.assertEqual(row['price'],dec(90))
        mark={'s':'BTCUSDT','E':NOW//1000,'T':NOW//1000+3000,'p':'100','i':'101','r':'.001'}
        self.m.consume(event('markPrice@1s',mark))
        r=self.m.consume(event('openInterest',{'symbol':'BTCUSDT','openInterest':'9','time':NOW//1000+1}))[0][1]
        self.assertEqual(r['timestamp'],NOW);self.assertNotIn('predicted_funding_rate',r)
        self.assertEqual(self.m.consume(event('markPrice@1s',mark)),[])
    def test_spot_bbo_fallback_and_session_reset(self):
        # 驗證 spot 時間回退、binary 原文解析以及斷線後重建狀態。
        r=event('bookTicker',{'s':'BTCUSDT','u':1,'a':'101','A':'2','b':'100','B':'3'},'binance')
        self.assertEqual(self.m.consume(r)[0][1]['timestamp'],NOW)
        import base64
        binary=dict(r,raw=base64.b64encode(r['raw'].encode()).decode(),encoding='base64')
        self.assertEqual(self.m.consume(binary)[0][1]['timestamp'],NOW)
        self.assertEqual(self.m.consume(dict(binary,raw='/w==')),[])
        begin={'kind':'event','event':'snapshot_begin','exchange':'binance','symbol':'BTCUSDT','channel':'depth@100ms','session':'s','generation':1,'local_timestamp':NOW}
        self.m.consume(begin);self.m.consume(event('depth@100ms',delta(),'binance'))
        self.assertEqual(len(self.m.consume(event('depthSnapshot',snapshot(),'binance',generation=1))),1)
        self.m.consume(dict(begin,event='session_end'))
        self.assertEqual(self.m.consume(event('depth@100ms',delta(102,101),'binance',session='new')),[])

    def test_upstream_snapshot_buffer_timestamp_and_gap(self):
        # 核對上游先套緩存再輸出快照、沿用快照時間；缺口停輸屬本地嚴格規則。
        begin={'kind':'event','event':'snapshot_begin','exchange':'binance-futures','symbol':'BTCUSDT',
               'channel':'depth@0ms','session':'s','generation':1,'local_timestamp':NOW}
        self.m.consume(begin)
        self.assertEqual(self.m.consume(event('depth@0ms',delta())),[])
        self.assertEqual(self.m.consume(event('depth@0ms',dict(delta(102,101),b=[['100','6']]))),[])
        rows=self.m.consume(event('depthSnapshot',dict(snapshot(),T=NOW//1000-20),generation=1))
        self.assertEqual(len(rows),1)
        self.assertEqual(rows[0][1]['bid_amount'],dec('6'))
        self.assertEqual(rows[0][1]['timestamp'],NOW-20000)
        self.assertEqual(rows[0][1]['local_timestamp'],NOW)
        # 深層更新不改最佳價；缺口後即使收到下一筆也不能沿用失效訂單簿。
        self.assertEqual(self.m.consume(event('depth@0ms',dict(delta(103,102),b=[['90','9']]))),[])
        self.assertEqual(self.m.consume(event('depth@0ms',delta(105,104))),[])
        self.assertEqual(self.m.consume(event('depth@0ms',delta(106,105))),[])
        self.assertEqual(self.m.issues['sequence_gap'],1)
        self.m.consume(dict(begin,generation=2))
        self.m.consume(event('depth@0ms',delta(107,106)))
        self.assertEqual(len(self.m.consume(event('depthSnapshot',snapshot(106),generation=2))),1)

    def test_upstream_ticker_change_and_timestamp_rules(self):
        # 核對 helper：相同數值不輸出，較舊事件不倒退時間，OI 沿用已知時間。
        mark={'s':'BTCUSDT','E':NOW//1000,'T':0,'p':'100','r':''}
        row=self.m.consume(event('markPrice@1s',mark))[0][1]
        self.assertNotIn('funding_rate',row);self.assertNotIn('index_price',row)
        self.assertEqual(self.m.consume(event('markPrice@1s',dict(mark,E=NOW//1000+10))),[])
        row=self.m.consume(event('ticker',{'s':'BTCUSDT','E':NOW//1000-10,'c':'101'}))[0][1]
        self.assertEqual(row['timestamp'],NOW+10000)
        row=self.m.consume(event('openInterest',{'symbol':'BTCUSDT','openInterest':'9'}))[0][1]
        self.assertEqual(row['timestamp'],NOW+10000)
        self.assertEqual(row['last_price'],dec('101'));self.assertEqual(row['mark_price'],dec('100'))
        self.assertNotIn('predicted_funding_rate',row)

    def test_json_numeric_price_keeps_decimal_precision(self):
        # 原文若以 JSON 數值傳送價格，也必須保留 Decimal 精度而非先轉浮點。
        record=event('trade',{'s':'BTCUSDT','t':9,'T':NOW//1000,'p':'PRICE','q':'2','m':False})
        record['raw']=record['raw'].replace('"PRICE"','100.1234567890123456789')
        row=self.m.consume(record)[0][1]
        self.assertEqual(row['price'],dec('100.1234567890123456789'))

class StorageTests(unittest.TestCase):
    """StorageTests 測試組：集中驗證對應模組的行為與失敗邊界。"""
    def test_replay_twice_and_compare_window(self):
        # 同一 raw 重播兩次應一致，對帳必須遵守明確時間窗。
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);run=root/'rawrun';(run/'raw').mkdir(parents=True)
            data={'s':'BTCUSDT','t':1,'T':NOW//1000,'p':'100.00','q':'1.00','m':False}
            r=dict(event('trade',data),seq=1,local_timestamp=NOW)
            (run/'raw/000001.jsonl').write_text(json.dumps(r)+'\n')
            atomic_json(run/'manifest.json',{'schema_version':2,'status':'stopped','started_us':NOW-10,'ended_us':NOW+10,'raw_records':1})
            a,b=root/'a',root/'b';process(run,a);process(run,b)
            for p in a.rglob('*.csv'):self.assertEqual(p.read_bytes(),(b/p.relative_to(a)).read_bytes())
            cmp=compare(a,b,root/'cmp',NOW-1,NOW+1)
            trade=next(x for x in cmp['results'] if x['type']=='trades');self.assertEqual(trade['shared_trade_ids'],1)
            self.assertEqual(trade['only_tardis_ids'],0)
            missing=compare(a,root/'none',root/'missing',NOW-1,NOW+1)
            self.assertTrue(all(x['assessment']=='missing_reference' for x in missing['results']))
            with self.assertRaises(FileExistsError):process(run,a)

class ComparisonTests(unittest.TestCase):
    """ComparisonTests 測試組：集中驗證對應模組的行為與失敗邊界。"""
    def test_trade_content_missing_ids_duplicates_and_end_exclusive(self):
        # 驗證 trade 內容差異、各方獨有 ID、重複列與不包含 end 的時間窗。
        from common import utc
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            def write(where,items):
                # 建立指定 trade 測試列，控制對帳差異與時間窗邊界。
                path=root/where/'binance-futures/trades'/f'{utc(NOW)}_BTCUSDT.csv';path.parent.mkdir(parents=True)
                with path.open('w',newline='') as f:
                    w=csv.DictWriter(f,fieldnames=SCHEMAS['trades']);w.writeheader()
                    for tid,price,t in items:w.writerow(dict(exchange='binance-futures',symbol='BTCUSDT',timestamp=t,local_timestamp=t+1,id=tid,side='buy',price=price,amount='1'))
            write('a',[(1,'100.0',NOW),(2,'101',NOW),(4,'102',NOW+10)])
            write('b',[(1,'99',NOW),(3,'101',NOW),(3,'101',NOW)])
            r=compare(root/'a',root/'b',root/'out',NOW,NOW+10)['results'][0]
            self.assertEqual(r['shared_trade_ids'],1);self.assertEqual(r['ids_with_matching_content'],0)
            self.assertEqual(r['only_ours_ids'],1);self.assertEqual(r['only_tardis_ids'],1)
            self.assertEqual(r['tardis']['duplicate_identical_rows'],1);self.assertEqual(r['mismatch_id_examples'],['1'])
            self.assertEqual(r['ours']['rows'],2)






# 原始 channel 必須保存每個訊息，重播結果須逐位元組一致。
DAY = 1792627200000000
CONFIG = {'markets': ['binance', 'binance-futures'],
          'symbols': ['BTCUSDT', 'ETHUSDT', 'SOLUSDT', 'GRTUSDT']}


def received(channel, data, seq=1, **extra):
    # 建立原始 WS／REST 回應，測試時可以覆寫 seq、metadata 與時間。
    kind = 'rest' if channel in ('depthSnapshot', 'openInterest') else 'ws'
    raw = json.dumps(data if kind == 'rest' else {'stream': f'btcusdt@{channel}', 'data': data})
    return dict(seq=seq, kind=kind, exchange='binance-futures', symbol='BTCUSDT', channel=channel,
                session='s', local_timestamp=DAY, time_unit='ms', raw=raw, **extra)


def read_csv(path):
    # 讀回 CSV 測試結果，保留字串以檢查原始精度與尾端零。
    with path.open(newline='', encoding='utf8') as f:
        return list(csv.DictReader(f))






class ModularTests(unittest.TestCase):
    """ModularTests 測試組：集中驗證對應模組的行為與失敗邊界。"""


    def test_market_adapters_and_protocol_boundaries(self):
        # 每個市場使用自己的訂閱與錯誤格式，不混用不相容商品代碼。
        from common.protocol import ADAPTERS
        adapter = transport.adapter
        for market in ADAPTERS:
            config=cfg_module.group_config(ADAPTERS[market]); actual=[f for f in cfg_module.configured_feeds(config) if f['exchange']==market]
            self.assertTrue(actual)
            for feed in actual:
                self.assertEqual(feed['exchange'],market)
                self.assertIn(feed['channel'],adapter(market).channels(market))
            error={'event':'error'} if market.startswith('okex') else ({'type':'error'} if market=='coinbase' else {'error':'bad'})
            self.assertEqual(adapter(market).classify(actual[0],error)[0],'error')
        OKX = importlib.import_module("01_collector.collectors.okx").Collector
        Upbit = importlib.import_module("01_collector.collectors.upbit").Collector
        self.assertEqual(OKX.application_heartbeat,'ping');self.assertFalse(Upbit.requires_ack)
        self.assertEqual(cfg_module.group_config('coinbase')['market_settings']['coinbase']['symbols'][0],'BTC-USD')
        self.assertEqual(cfg_module.group_config('okx')['market_settings']['okex-swap']['symbols'][0],'BTC-USDT-SWAP')
    def test_non_binance_normalization_rejected(self):
        # 未實作的市場正規化必須拒絕，不產生空的假結果。
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);run=root/'input';run.mkdir()
            atomic_json(run/'manifest.json',{'schema_version':2,'started_us':NOW,'status':'stopped','raw_records':0,
                        'config':{'markets':['bybit'],'symbols':['BTCUSDT']}})
            with self.assertRaisesRegex(ValueError,'Binance only'):process(run,root/'out')
            self.assertFalse((root/'out').exists())
    def test_legacy_raw_read_and_mapping_without_duplicate_implementation(self):
        # 舊 JSONL 按 seq 重播到新 mapper，不保留第二套採集／轉換程式。
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);run=root/'old';(run/'raw').mkdir(parents=True)
            rows=[dict(event('depth@0ms',delta()),kind='event',event='connected'),
                  dict(event('depth@0ms',delta()),kind='message'),
                  dict(event('depthSnapshot',snapshot()),kind='data'),
                  dict(event('trade',{'s':'BTCUSDT','t':7,'p':'100.00','q':'1','m':False,'T':NOW//1000}),kind='message')]
            for seq,row in enumerate(rows,1):row['seq']=seq
            # 系統時鐘倒退造成分檔交錯，重播仍須依全域 seq 排序。
            (run/'raw/a.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in rows[::2]))
            (run/'raw/b.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in rows[1::2]))
            atomic_json(run/'manifest.json',{'raw_schema_version':1,'exchange':'binance-futures','symbol':'BTCUSDT',
                        'status':'complete','started_us':NOW,'ended_us':NOW+1,'raw_records':4})
            self.assertEqual([r['seq'] for r in read_records(run)],[1,2,3,4])
            report=process(run,root/'normalized')
            self.assertEqual(sum(n for p,n in report['rows'].items() if '/quotes/' in p),1)
            self.assertEqual(sum(n for p,n in report['rows'].items() if '/trades/' in p),1)


class LoggingTests(unittest.TestCase):
    """LoggingTests 測試組：集中驗證對應模組的行為與失敗邊界。"""
    def test_timestamp_format_rotation_and_console_not_duplicated(self):
        # 驗證每行時間前綴、traceback、日誌大小輪替，以及重複初始化不增生終端 handler。
        from common import LOG, configure_logging, close_log
        import io
        old_handlers, old_level, old_propagate = LOG.handlers[:], LOG.level, LOG.propagate
        LOG.handlers = []
        try:
            with tempfile.TemporaryDirectory() as d, patch('sys.stderr',new_callable=io.StringIO):
                path=Path(d)/'collector.log'
                handler=configure_logging(path,max_bytes=500,backups=2)
                configure_logging()
                self.assertEqual(sum(getattr(h,'_market_console',False) for h in LOG.handlers),1)
                for n in range(30):LOG.info('event=test n=%s payload=%s',n,'x'*100)
                try:raise RuntimeError('test failure')
                except RuntimeError:LOG.exception('event=example_error')
                close_log(handler)
                paths=list(Path(d).glob('collector.log*'))
                self.assertEqual(len(paths),3)
                lines=[line for p in paths for line in p.read_text().splitlines()]
                self.assertTrue(any('RuntimeError: test failure' in line for line in lines))
                for line in lines:
                    self.assertRegex(line,r'^\[\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}[+-]\d{2}:\d{2}\] ')
                self.assertNotIn(handler,LOG.handlers)
        finally:
            for handler in LOG.handlers:handler.close()
            LOG.handlers=old_handlers;LOG.setLevel(old_level);LOG.propagate=old_propagate


class SourceStyleTests(unittest.TestCase):
    """維護可讀性規則，避免後續修改再次出現過長或缺少說明的函式。"""
    def test_function_length_and_opening_comments(self):
        # 掃描自行維護的程式與測試，包含裝飾器、註解及空白行的總長度。
        import ast
        import io
        import tokenize
        root = Path(__file__).resolve().parents[1]
        paths = [path for path in root.rglob('*.py') if 'output' not in path.relative_to(root).parts]
        for path in paths:
            source = path.read_text()
            lines = source.splitlines()
            for node in ast.walk(ast.parse(source)):
                if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    continue
                label = f'{path.relative_to(root)}:{node.lineno} {node.name}'
                start = min([node.lineno] + [item.lineno for item in node.decorator_list])
                self.assertLessEqual(node.end_lineno - start + 1, 50, label)
                before = [line.strip() for line in lines[node.lineno:node.body[0].lineno - 1] if line.strip()]
                self.assertTrue(before and before[0].startswith('#'), label)
            # 中文字檢查阻止純英文註解；繁簡與內容是否正確仍需人工閱讀。
            for token in tokenize.generate_tokens(io.StringIO(source).readline):
                if token.type == tokenize.COMMENT and not token.string.startswith('#!'):
                    self.assertRegex(token.string, r'[\u4e00-\u9fff]', f'{path}:{token.start[0]}')
