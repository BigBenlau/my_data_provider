"""用實際歸檔、收據及 01 的預設原生封包核對深度告警的離線複核。"""
from contextlib import closing
import json
from pathlib import Path
import shutil
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'tests'))
from test_channel_archive import DAY, capture, old
from test_continuous_archive import cohorts, merge, seal
from raw_history.__main__ import parser
from raw_history.audit.depth import coverage_counts, inspect


class DepthGapTests(unittest.TestCase):
    def setUp(self):
        # 測試資料同時有兩條獨立連續的分支、真正未接通的更新及相同序號的其他商品。
        area = tempfile.TemporaryDirectory()
        self.addCleanup(area.cleanup)
        self.base = Path(area.name).resolve()
        self.root = self.base/'merged/binance'
        self.capture = self.base/'batch/binance'
        self.capture.parent.mkdir()
        config = old.config()
        for market in config['market_settings'].values():
            market['symbols'] = ['BTCUSDT','ETHUSDT']
        cohorts.attach(self.capture,self.root,config)
        a = [self.depth(99,100,1),self.depth(100,110,2),self.depth(110,130,4),self.depth(200,230,6)]
        b = [self.depth(99,100,1),self.depth(100,115,3),self.depth(115,130,5),self.depth(200,230,6)]
        a += [self.depth(130,200,7,symbol='ETHUSDT'),self.depth(90,100,8,spot=True),self.depth(100,110,9,spot=True)]
        b += [self.depth(110,140,10,spot=True),self.depth(150,160,11,spot=True)]
        for slot,rows in [('A',a),('B',b)]:
            seal(self.capture,slot,rows,DAY+1200)
        merge.merge_once(self.root)
        self.future = 'binance-futures/BTCUSDT/depth@0ms'
        self.spot = 'binance/BTCUSDT/depth@100ms'

    def depth(self, previous, current, offset, symbol='BTCUSDT', spot=False):
        # 模擬現貨 U 為首個更新，期貨 pu 指向上一個更新終點。
        market, channel = ('binance','depth@100ms') if spot else ('binance-futures','depth@0ms')
        row = old.event(channel,current,market,DAY*1_000_000+offset)
        obj = json.loads(row['raw'])
        obj['stream'] = symbol.lower()+'@'+channel
        obj['data'].update(s=symbol,U=previous+1,pu=previous)
        if spot:
            del obj['data']['pu']
        return dict(row,symbol=symbol,raw=json.dumps(obj))

    def check(self,*options,start='2024-01-01T00:00:00Z',end='2024-01-01T00:01:00Z'):
        # 參數以實際 CLI 解析，原文從 01 的 gzip 讀回。
        args = parser().parse_args(['depth-gaps','--root',str(self.root),'--receive-from',start,'--receive-to',end,*options])
        with closing(sqlite3.connect(':memory:')) as db:
            return inspect(args,db)

    def test_okx_chain_loop_reset_and_gap(self):
        # 原生自環及維護重設分開列出，跳過上一個更新的斷鏈仍須報告。
        from test_normalize_markets import okx
        self.root = self.base/'merged/okx'
        source = self.base/'batch/okx'
        cohorts.attach(source,self.root,old.config('okx'))
        feed = 'okex-swap/BTC-USDT-SWAP/books'
        rows = []
        for i,(prev,seq) in enumerate([(-1,90),(90,100),(100,100),(100,10),(10,20),(30,40)]):
            item = dict(ts=str(DAY*1000+i),prevSeqId=prev,seqId=seq,bids=[['99','1','0','1']],asks=[['101','2','0','1']])
            row = okx('books',item,'snapshot' if prev<0 else 'update')
            rows.append(dict(row,local_timestamp=DAY*1_000_000+i))
        for slot in 'AB':
            seal(source,slot,rows,DAY+1200)
        merge.merge_once(self.root)
        report = self.check('--gap',feed,'90','100','--gap',feed,'100','100',
                            '--gap',feed,'100','10','--gap',feed,'20','40')
        self.assertEqual([r['outcome'] for r in report['gaps']],
                         ['direct_chain','self_loop','native_reset','not_connected_in_window'])

    def test_count_coverage_by_symbol_market_channel_and_current_state(self):
        # 只計窗內進入狀態的通報，恢復、選窗終點及另一商品的告警不可灌入 BTC。
        options = ['coverage','--root',str(self.root),'--from','2024-01-01T00:00:00Z','--to','2024-01-01T00:01:00Z']
        cases = [(self.spot,1,'healthy','degraded'),(self.future,3,'degraded','uncovered'),
                 (self.future,4,'uncovered','healthy'),(self.spot,60,'healthy','uncovered'),
                 ('binance/GRTUSDT/bookTicker',5,'quiet','uncovered')]
        with closing(sqlite3.connect(self.root/'_state/merge.sqlite')) as db,db:
            db.executemany('INSERT INTO coverage_changes VALUES(?,?,?,?)',
                           [('run/A',feed,(DAY+offset)*10**6,json.dumps(dict(previous=a,current=b)))
                            for feed,offset,a,b in cases])
        all_symbols = coverage_counts(parser().parse_args(options))
        self.assertEqual(all_symbols['notices_by_symbol']['GRTUSDT']['uncovered'],1)
        result = coverage_counts(parser().parse_args([*options,'--symbols','BTCUSDT','ETHUSDT']))
        self.assertEqual(result['notices_by_symbol'],dict(BTCUSDT=dict(uncovered=1,degraded=1),ETHUSDT=dict(uncovered=0,degraded=0)))
        self.assertEqual(result['notices_by_feed'][self.future]['uncovered'],1)
        self.assertEqual(result['notices_by_feed'][self.spot]['degraded'],1)

    def test_pinned_routes_fork_and_disconnected(self):
        # 同一檔案供多個告警共用一次。其他商品、僅單端、未收匯合邊都不能消除告警。
        report = self.check('--gap',self.future,'110','115','--gap',self.future,'130','230',
                            '--gap',self.future,'100','130','--gap',self.future,'100','500',
                            '--gap',self.spot,'100','140','--gap',self.spot,'140','160')
        self.assertEqual(report['feeds'][self.future]['outcomes'],
                         dict(joined_fork=1,direct_chain=1,not_connected_in_window=1,missing_endpoint=1))
        self.assertEqual(report['feeds'][self.spot]['outcomes'],dict(direct_chain=1,not_connected_in_window=1))
        fork = report['gaps'][0]
        self.assertEqual((fork['common_previous_u'],fork['common_next_u']), (100,130))
        self.assertEqual(fork['start_record']['received_utc'],'2024-01-01T00:00:00.000002+00:00')
        limited = self.check('--gap',self.future,'110','115', end='2024-01-01T00:00:00.000004Z')
        self.assertEqual(limited['gaps'][0]['outcome'],'not_connected_in_window')

    def test_reported_clock_differs_from_receive_clock(self):
        # 製造晚一天登記的缺口，並核對 resolved 篩選及半開的兩個時窗。
        with closing(sqlite3.connect(self.root/'_state/merge.sqlite')) as db,db:
            db.execute("INSERT INTO gaps VALUES('__merged__',?,110,115,?,2)",(self.future,DAY+86400))
            db.execute("INSERT INTO gaps VALUES('__merged__',?,100,130,?,1)",(self.future,DAY+86401))
            db.execute("INSERT INTO gaps VALUES('A',?,130,230,?,2)",(self.future,DAY+86400))
        args = ['--reported-from','2024-01-02T00:00:00Z','--reported-to','2024-01-02T00:00:02Z']
        report = self.check(*args)
        self.assertEqual([r['outcome'] for r in report['gaps']],['joined_fork'])
        self.assertEqual(report['gaps'][0]['reported_utc'],'2024-01-02T00:00:00+00:00')
        self.assertEqual(report['feeds']['binance-futures/ETHUSDT/depth@0ms']['checked'],0)
        self.assertEqual(len(self.check(*args,'--all-reported')['gaps']),2)

    def test_missing_or_corrupt_receipt_and_live_tail(self):
        # 拒絕未驗證尾段及壞 gzip，不用已解出的早期更新製造覆蓋證據。
        with self.assertRaisesRegex(ValueError,'unmerged worker input'):
            self.check('--gap',self.future,'100','130',end='2024-01-02T00:00:00Z')
        day = next((self.root/'archive').glob('*.gz'))
        day.write_bytes(day.read_bytes()[:-4])
        with self.assertRaises((OSError, ValueError, EOFError)):
            self.check('--gap',self.future,'100','130')
        with closing(sqlite3.connect(self.root/'archive/catalog.sqlite')) as db,db:
            db.execute('DELETE FROM members')
        with self.assertRaisesRegex(ValueError,'incomplete verified archive receipt'):
            self.check('--gap',self.future,'100','130')

    def test_finalized_portable_sample_and_wrong_count(self):
        # 上一代封尾日檔只有 catalog 末序號，完全移除工作目錄仍可按更新 ID 核對。
        legacy = self.base/'legacy/binance'
        capture.initialize_run(legacy,old.config())
        for seat in 'AB':
            seal(legacy,seat,[self.depth(99,100,1),self.depth(100,110,2)],DAY+1200,stopped=True)
        merge.merge_once(legacy,finalize=True)
        self.root = self.base/'portable'
        shutil.copytree(legacy/'archive',self.root/'archive')
        shutil.copy(legacy/'manifest.json',self.root/'manifest.json')
        result = self.check('--gap',self.future,'100','110')
        self.assertIsNone(result['verified_through_utc'])
        self.assertEqual(result['gaps'][0]['outcome'],'direct_chain')
        path = self.root/'manifest.json'
        manifest = json.loads(path.read_bytes())
        old.atomic_json(path,dict(manifest,raw_records=manifest['raw_records']+1))
        with self.assertRaisesRegex(ValueError,'count differs'):
            self.check('--gap',self.future,'100','110')

    def test_later_verified_batch_can_supply_earlier_receive_window(self):
        # 後一份正式收據也可能包含接收時間落在原窗內的行情，首次跨窗水位不可當搜尋上限。
        before = self.check('--gap',self.future,'130','230')
        self.assertEqual(before['gaps'][0]['outcome'],'not_connected_in_window')
        for seat in 'AB':
            mark = json.loads((self.capture/'workers'/seat/'sealed.json').read_bytes())
            seal(self.capture,seat,[self.depth(130,200,12)],DAY+1800,first=mark['last']+1)
        merge.merge_once(self.root)
        after = self.check('--gap',self.future,'130','230')
        self.assertGreater(after['through_seq'],before['through_seq'])
        self.assertEqual(after['gaps'][0]['outcome'],'direct_chain')

    def test_other_day_is_not_read_or_used_as_evidence(self):
        # 即使下一接收日已正式歸檔，該日的端點也不能拿來證明本窗；額外的日檔完全不需解壓。
        for seat in 'AB':
            mark = json.loads((self.capture/'workers'/seat/'sealed.json').read_bytes())
            row = self.depth(230,250,86_400_000_001)
            seal(self.capture,seat,[row],DAY+86400+1200,first=mark['last']+1)
        merge.merge_once(self.root)
        later = self.root/'archive/2024-01-02.jsonl.gz'
        later.write_bytes(b'corrupt future member')
        results = self.check('--gap',self.future,'100','130','--gap',self.future,'230','250')['gaps']
        self.assertEqual([r['outcome'] for r in results],['direct_chain','missing_endpoint'])
        with self.assertRaises((ValueError, OSError, EOFError)):
            self.check('--gap',self.future,'230','250',start='2024-01-02T00:00:00Z',end='2024-01-02T00:01:00Z')
