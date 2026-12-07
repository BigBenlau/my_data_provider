"""固定原文驗收跨封段排序、缺成員、跨日更正、設定覆蓋及雙席修復。"""
from contextlib import closing
import csv
import gzip
import importlib
import json
from pathlib import Path
from unittest.mock import patch
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest

from common import SCHEMAS,atomic_json,utc
from common.source_coverage import DAY_US,MARGIN_US
from test_channel_archive import DAY,archive,capture,merge,native,norm,old,ready

compare = importlib.import_module('03_compare.03_compare_tardis')
health = importlib.import_module('01_collector.ops.ws_health')
probe = importlib.import_module('01_collector.runtime.network.capture_probe')
MID = DAY*1_000_000


def book(number, offset, snapshot):
    # 事件與接收的相對順序可獨立調整，深度更新會改變真正的一檔。
    channel = 'orderbook.50'
    data = dict(s='BTCUSDT',u=number,b=[['40',str(number)]],a=[['44','1']])
    msg = dict(topic=channel+'.BTCUSDT',ts=DAY*1000+number,type='snapshot' if snapshot else 'delta',data=data)
    return dict(exchange='bybit',symbol='BTCUSDT',channel=channel,session='s',kind='ws',
                local_timestamp=MID+offset*1_000_000,raw=json.dumps(msg))


def raw_fixture(root, records, config):
    # 直接寫入舊式 v3 封段，使兩種 01 佈局都經過正式 02 入口。
    (root/'raw').mkdir(parents=True)
    with (root/'raw/1.jsonl').open('w') as f:
        for n,row in enumerate(records,1):
            f.write(json.dumps(dict(row,seq=n))+'\n')
    atomic_json(root/'manifest.json',dict(schema_version=3,status='stopped',started_us=MID-DAY_US,
                ended_us=MID+2*DAY_US,raw_records=len(records),config=config,health_at_stop={'data_quality':'healthy'}))


def csv_file(root,market,target,day,symbol,records):
    # 參考檔依接收日命名；同一事件可落在另一個名義日期的 gzip。
    path = root/market/target/f'{day}_{symbol}.csv.gz'
    path.parent.mkdir(parents=True,exist_ok=True)
    with gzip.open(path,'wt',newline='') as handle:
        writer = csv.DictWriter(handle,fieldnames=SCHEMAS[target])
        writer.writeheader()
        writer.writerows(dict(r,exchange=market,symbol=symbol) for r in records)
    return path


class PipelineBoundaryTests(unittest.TestCase):
    def setUp(self):
        # 全案例只使用臨時批次及實際 CLI/資料庫格式。
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()

    def test_cross_cut_waits_for_immature_peer_then_orders_quotes(self):
        # B 第二段的快照先於 A 第一段的增量，B 尚未成熟時連 A 的已封檔也須保留。
        run = self.root/'run'
        capture.initialize_run(run,old.config('bybit'))
        a = ready(run,'A',[book(2,90,False)],DAY+120)
        trade = native('bybit','bybit','publicTrade','BTCUSDT',1,MID+5_000_000)
        ready(run,'B',[trade],DAY+10)
        b = ready(run,'B',[book(1,20,True)],DAY+110,age=30,first=2)
        merge.merge_once(run)
        self.assertTrue(a.exists() and b.exists())
        self.assertEqual([r['channel'] for r in old.read_records(run)],['publicTrade'])
        meta = b.with_suffix('.ready')
        atomic_json(meta,dict(json.loads(meta.read_bytes()),closed=time.time()-310))
        merge.merge_once(run,finalize=True)
        self.assertEqual([r['local_timestamp'] for r in old.read_records(run)],
                         [MID+n*1_000_000 for n in (5,20,90)])
        out = self.root/'csv'
        norm.replay(norm.mapper_for('bybit'),run,out,batch_size=1)
        with next((out/'bybit/quotes').glob('*.csv')).open() as f:
            self.assertEqual([row['bid_amount'] for row in csv.DictReader(f)],['1','2'])
        self.assertFalse(a.exists() or b.exists())

    def test_legacy_reversed_depth_session_fence(self):
        # 舊檔增量先於可銜接快照，另一路無快照的更新不能套到該快照。
        run,out = self.root/'run',self.root/'out'
        raw_fixture(run,[dict(book(3,2,False),session='retired'),book(2,4,False),book(1,3,True)],old.config('bybit'))
        report = norm.replay(norm.mapper_for('bybit'),run,out,batch_size=1)
        self.assertEqual(report['rows']['bybit/quotes/2024-01-01_BTCUSDT.csv'],2)
        self.assertEqual(report['mapper_issues']['native_depth_reordered'],1)
        self.assertTrue(any(w.get('first_seq')==1 for w in report['recovery_warnings']))

    def test_missing_trade_archive_preserves_ready_book(self):
        # 成交成員遺失時，仍能在原快照後繼續發布深度報價，兩種缺口各自歸屬。
        run,out = self.root/'run',self.root/'out'
        config = old.config('bybit')
        trade = native('bybit','bybit','publicTrade','BTCUSDT',1,MID+2_000_000)
        rows = [book(1,1,True),trade,book(2,3,False)]
        with closing(old.MergeStore(run,config)) as store:
            for position, row in enumerate(rows,1):
                old.send(store,'A',[row],position)
                store.seal()
        atomic_json(run/'manifest.json',dict(schema_version=3,archive_layout_version=2,capture_mode='sealed_workers',status='stopped',run_id='scope',started_us=MID-1,
                    ended_us=MID+5_000_000,raw_records=3,config=config))
        with closing(sqlite3.connect(run/'_state/merge.sqlite')) as db,db:
            db.execute('UPDATE sealed_at SET closed=0')
        archive.archive_run(run)
        with closing(sqlite3.connect(run/'archive/catalog.sqlite')) as db:
            name, offset = db.execute('SELECT path,start FROM members JOIN sources ON members.source=sources.name '
                                      'WHERE sources.first=2').fetchone()
        with (run/'archive'/name).open('r+b') as stream:
            stream.seek(offset)
            stream.write(b'bad')

        report = norm.replay(norm.mapper_for('bybit'),run,out)
        self.assertEqual(report['rows']['bybit/quotes/2024-01-01_BTCUSDT.csv'],2)
        gap = next(w for w in report['recovery_warnings'] if w['reason']=='sequence gap')
        self.assertEqual([(s['channel'],s['symbol']) for s in gap['affected_sources']],[('publicTrade','BTCUSDT')])

    def test_midnight_late_revision_missing_symbol_and_pair_export(self):
        # 1 秒與超過一天的遲到都落回事件日；未收到任何訊息的 ETH 仍進入零覆蓋分母。
        run,out,ref = (self.root/n for n in ('run','ours','ref'))
        config = dict(markets=['bybit'],market_settings={'bybit':dict(symbols=['BTCUSDT','ETHUSDT'],channels=['publicTrade'])})
        early, late = MID-500_000,MID-200_000
        receives = (MID+1_000_000,MID+DAY_US+121_000_000)
        records,expected = [],[]
        for number,(event,local) in enumerate(zip((early,late),receives),1):
            row = native('bybit','bybit','publicTrade','BTCUSDT',number,local)
            obj = json.loads(row['raw'])
            obj['data'][0].update(i=str(number),T=event//1000,p='40',v='1')
            records.append(dict(row,raw=json.dumps(obj)))
            expected.append(dict(id=str(number),side='buy',price='40',amount='1',timestamp=event,local_timestamp=local))
        raw_fixture(run,records,config)
        report = norm.replay(norm.mapper_for('bybit'),run,out,day=utc(receives[1]))
        day = utc(early)
        revised = out/report['revisions'][day]
        self.assertEqual(json.loads((revised/'normalization_report.json').read_bytes())['rows'][f'bybit/trades/{day}_BTCUSDT.csv'],2)
        for row in expected:
            csv_file(ref,'bybit','trades',utc(row['local_timestamp']),'BTCUSDT',[row])
        csv_file(ref,'bybit','trades',day,'ETHUSDT',[expected[0]])
        csv_file(ref,'bybit','trades',day,'OTHER',[expected[0]])
        results = compare.compare(revised,ref,self.root/'compare',early,late+1)
        btc,eth = results['results']
        self.assertEqual((btc['shared_trade_ids'],eth['assessment'],eth['tardis_id_coverage']),(2,'missing_local',0))
        self.assertIn(day,btc['missing_reference_receive_dates'])
        self.assertEqual((results['coverage_by_market_type'][0]['matched'],results['coverage_by_market_type'][0]['reference']),(2,3))
        current = compare.compare(out,ref,self.root/'later',MID+DAY_US,MID+2*DAY_US)
        self.assertEqual(current['revisions'][day]['status'],'compared')
        script = Path(compare.__file__).with_name('export_pair_differences.py')
        data = subprocess.check_output([sys.executable,str(script),'--ours',str(revised),'--tardis',str(ref),'--date',day,
                    '--market','bybit','--symbol','BTCUSDT','--channel','trades','--start',str(early),'--end',str(late+1),'--sample','2'])
        self.assertEqual(json.loads(data)['differences'],dict(ours={},tardis={}))

    def test_whole_configured_run_empty_and_scope_changes(self):
        # 一份 CSV 都沒有仍按凍結的設定列出雙缺；換 run 移除的商品只比較實際生效區間。
        ours,ref = self.root/'ours',self.root/'ref'
        ours.mkdir()
        base = dict(started_us=MID,ended_us=MID+4,expected_sources={'bybit':dict(symbols=['A'],outputs={'trades':['publicTrade']})})
        second = dict(started_us=MID+5,ended_us=MID+10,expected_sources={'bybit':dict(symbols=['B'],outputs={'trades':['publicTrade']})})
        atomic_json(ours/'normalization_report.json',dict(status='complete',inputs=[base,second]))
        rows = [dict(id=str(i),side='buy',price=1,amount=2,local_timestamp=MID+i,timestamp=MID+i) for i in (3,7)]
        csv_file(ref,'bybit','trades',utc(MID),'A',rows)
        a,b = compare.compare(ours,ref,self.root/'out',MID,MID+10)['results']
        self.assertEqual((a['assessment'],a['tardis']['rows'],b['assessment']),('missing_local',1,'missing_both'))
        self.assertEqual(a['event_intervals_us'],[[MID,MID+5]])

    def test_native_depth_post_snapshot_reorder_and_unrelated_bad_envelope(self):
        # 已成簿後前序較遲抵達，先改買側再改賣側；成交缺 raw 不得重置深度。
        run,out = self.root/'run',self.root/'out'
        one,two,three = book(1,1,True),book(2,3,False),book(3,2,False)
        obj = json.loads(three['raw'])
        obj['data'].update(b=[],a=[['44','3']])
        three['raw'] = json.dumps(obj)
        invalid = dict(two,channel='publicTrade')
        del invalid['raw']
        raw_fixture(run,[one,three,invalid,two],old.config('bybit'))
        report = norm.replay(norm.mapper_for('bybit'),run,out)
        with next((out/'bybit/quotes').glob('*.csv')).open() as f:
            self.assertEqual([(r['bid_amount'],r['ask_amount']) for r in csv.DictReader(f)],[('1','1'),('2','1'),('2','3')])
        self.assertEqual(report['recovery_warnings'][0]['channel'],'publicTrade')

    def test_binance_native_chain_accepts_late_predecessor(self):
        # 現貨用 U/u、期貨用 pu；以前序 103、102 倒置的原文與順序控制組逐欄比對。
        for market,channel in (('binance','depth@100ms'),('binance-futures','depth@0ms')):
            with self.subTest(market=market):
                def delta(i):
                    # 讓 U/u、pu 與價量反映同一個可驗證的原生更新。
                    row = old.event(channel,i,market,MID+i*1000)
                    obj = json.loads(row['raw'])
                    obj['data'].update(b=[['99',str(i)]])
                    row['raw'] = json.dumps(obj)
                    return row
                begin = dict(delta(100),kind='event',event='snapshot_begin',generation=1)
                snap = dict(begin,kind='rest',channel='depthSnapshot',raw=json.dumps(dict(lastUpdateId=100,
                                    bids=[['99','1'],['98','3']],asks=[['101','1'],['102','3']])))
                seen = []
                for label,order in [('a',[101,102,103]),('b',[101,103,102])]:
                    root,out = self.root/(market+label),self.root/(market+label+'-out')
                    raw_fixture(root,[begin,snap,*map(delta,order)],dict(markets=[market]))
                    norm.replay(norm.mapper_for('binance'),root,out)
                    with next((out/market/'quotes').glob('*.csv')).open() as f:
                        seen.append(list(csv.DictReader(f)))
                self.assertEqual([r['bid_amount'] for r in seen[0]],['101','102','103'])
                self.assertEqual(*seen)

    def test_active_peer_after_gracefully_stopped_worker(self):
        # 正常停妥的 A 已無待交付原文，B 的成熟檔可前進；重新啟動 A 仍保有耐久排序水位。
        run = self.root/'fixed'
        capture.initialize_run(run,old.config())
        ready(run,'A',[],DAY)
        ready(run,'B',[old.event(local=MID+600_000_000)],DAY+660)
        atomic_json(run/'workers/B/sealed.json',dict(worker='B',last=1,boundary=DAY+660,stopped=False))
        self.assertEqual(merge.merge_once(run)['verified_through_seq'],1)

    def test_intraday_late_and_uncovered_historical_revision(self):
        # 追蹤晚五分鐘的同日成交。新 run 只有較早日的延遲列時，既有歷史不可被當作已合併。
        run,out,ref = (self.root/n for n in ('run','ours','ref'))
        config = dict(markets=['bybit'],market_settings={'bybit':dict(symbols=['BTCUSDT'],channels=['publicTrade'])})
        start = MID+300_000_000
        row = native('bybit','bybit','publicTrade','BTCUSDT',1,start)
        raw_fixture(run,[row],config)
        report = norm.replay(norm.mapper_for('bybit'),run,out,start=start,end=start+60_000_000)
        revised = out/report['revisions'][utc(start)]
        self.assertEqual(json.loads((revised/'normalization_report.json').read_bytes())['end_us'],start+60_000_000)
        result = compare.compare(out,ref,self.root/'cmp',start,start+60_000_000)
        self.assertEqual(result['revisions'][utc(start)]['status'],'compared_to_cutoff')
        meta = json.loads((run/'manifest.json').read_bytes())
        atomic_json(run/'manifest.json',dict(meta,started_us=start))
        newer = self.root/'new'
        norm.replay(norm.mapper_for('bybit'),run,newer,start=start,end=start+60_000_000)
        result = compare.compare(newer,ref,self.root/'partial',start,start+60_000_000,local_history=revised)
        self.assertEqual(result['revisions'][utc(start)]['status'],'needs_combined_replay')

    def test_cold_index_failure_rolls_back_ordered_prefix_before_retry(self):
        # 同批第一筆已索引後第二筆讀冷盤失敗，重跑前連第一筆的正式 seq 也不能提前提交。
        run = self.root/'run'
        config = old.config()
        entries = [(who,dict(old.event(number=n,local=MID+n),delivery_sequence=seq))
                   for who,n,seq in [('A',1,1),('B',2,1),('A',3,2)]]
        with closing(old.MergeStore(run,config)) as store:
            store.db.executescript(merge.SCHEMA)
            consume = store.consume
            def fault(who,record):
                # 僅封鎖 B，使繼續處理 A 的錯誤實作會立即被看見。
                if who=='B':
                    raise OSError('injected history index outage')
                return consume(who,record)
            with patch.object(store,'consume',side_effect=fault):
                with self.assertRaisesRegex(Exception,'history index outage'):
                    store.ingest_ordered(entries)
            self.assertEqual(store.db.execute('SELECT seq,written FROM output').fetchone(),(0,0))
            self.assertEqual((store.cursor('A'),store.cursor('B')),(0,0))
            store.ingest_ordered(entries)
        self.assertEqual([r['local_timestamp'] for r in old.read_records(run)],[MID+1,MID+2,MID+3])

    def test_retired_symbol_late_reference_reopens_its_event_day(self):
        # OLD 在新日已停收，03 仍須發現接收日檔中的前日事件，同時不增加新日的 OLD 分母。
        ours,ref,history = (self.root/n for n in ('ours','ref','previous'))
        ours.mkdir()
        history.mkdir()
        def item(symbol,lo,hi):
            # 兩份歷史設定涵蓋不同商品及各自的收集期間。
            return dict(run=symbol,started_us=lo,ended_us=hi,
                        expected_sources={'bybit':dict(symbols=[symbol],outputs={'trades':['publicTrade']})})
        a,b = item('OLD',MID-DAY_US,MID-1),item('NEW',MID,MID+DAY_US)
        atomic_json(ours/'normalization_report.json',dict(status='complete',inputs=[a,b],start_us=MID,end_us=MID+DAY_US))
        atomic_json(history/'normalization_report.json',dict(status='complete',inputs=[a],start_us=MID-DAY_US,end_us=MID))
        trade = dict(id='old',timestamp=MID-1,local_timestamp=MID+3*60_000_000,price=1,amount=1,side='buy')
        csv_file(ref,'bybit','trades',utc(MID),'OLD',[trade])
        result = compare.compare(ours,ref,self.root/'out',MID,MID+DAY_US,local_history=history)
        self.assertEqual([row['symbol'] for row in result['results']],['NEW'])
        revised = self.root/'out'/result['revisions'][utc(MID-1)]['output']
        row, = json.loads(revised.read_bytes())['results']
        self.assertEqual((row['symbol'],row['assessment'],row['only_tardis_ids']),('OLD','missing_local',1))

    def test_live_same_day_requires_both_durable_receive_frontiers(self):
        # 指定非午夜結束時刻，兩席都走完額外兩分鐘才開放同一份凍結前綴。
        run = self.root/'live'
        capture.initialize_run(run,old.config())
        end = MID+15_000_000
        for who in ('A','B'):
            ready(run,who,[],(end+MARGIN_US-1)/1e6)
            atomic_json(run/'workers'/who/'sealed.json',dict(worker=who,last=0,boundary=(end+MARGIN_US-1)/1e6,stopped=False))
        merge.merge_once(run)
        with self.assertRaisesRegex(ValueError,'unmerged worker'):
            norm.replay(norm.mapper_for('binance'),run,self.root/'early',start=MID+1,end=end)
        for who in ('A','B'):
            atomic_json(run/'workers'/who/'sealed.json',dict(worker=who,last=0,boundary=(end+MARGIN_US)/1e6,stopped=False))
        merge.merge_once(run)
        report = norm.replay(norm.mapper_for('binance'),run,self.root/'finished',start=MID+1,end=end)
        self.assertEqual(report['inputs'][0]['requested_receive_through_us'],end+MARGIN_US)
