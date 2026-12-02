"""驗證伺服器升級前後兩個 run 的 CSV 交接。"""
from contextlib import closing
import csv
import fcntl
import importlib
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from test_replay_options import MS, STAGE, bybit, jsonl, manifest, trade

norm = importlib.import_module('02_normalize_tardis.normalization')
BASE = MS * 1000


def make_pair(directory, family):
    # 新舊來源保留相同事件時間與成交 ID，以不同接收時間辨識輸出來源。
    old, new = [directory / group / family for group in ('z-old', 'a-new')]
    for root, start, end, offset in ((old,0,8000,80),(new,2000,12000,90)):
        rows = [dict(trade(family,i,i), local_timestamp=BASE+offset+i) for i in range(1,8)]
        manifest(root, family, len(rows), started_us=BASE+start, ended_us=BASE+end)
        (root/'raw/1.jsonl').write_bytes(jsonl(rows))
    return old, new


def rows_for(output, target):
    # 讀取本例同一事件日的結果。
    with next(output.glob(f'*/{target}/*.csv')).open() as stream:
        return list(csv.DictReader(stream))


class HandoverTests(unittest.TestCase):
    def setUp(self):
        # 測試各自使用新目錄，保留原始分段及獨立的輸出路徑。
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.work = Path(directory.name)

    def test_parallel_pair_reads_both_runs(self):
        # 兩家各自讀完兩個來源，配對完全相同的行情並保留舊接收時間。
        for family in ('bybit','upbit'):
            make_pair(self.work,family)
        out = self.work/'csv'
        cmd = [sys.executable, str(STAGE/'02_normalize_tardis.py'), '--exchange','bybit','upbit',
               '--previous-input',str(self.work/'z-old'),'--input',str(self.work/'a-new'),'--output',str(out)]
        child = subprocess.run(cmd,capture_output=True,text=True,check=True)
        self.assertEqual(set(json.loads(child.stdout)),{'bybit','upbit'})
        for family in ('bybit','upbit'):
            report = json.loads((out/family/'normalization_report.json').read_text())
            merge = report['run_merge']
            self.assertEqual((merge['previous_raw_records'], merge['current_raw_records']), (7, 7))
            self.assertEqual((merge['previous_rows'], merge['current_rows'], merge['matched_rows'], merge['output_rows']),
                             (7, 7, 7, 7))
            rows = rows_for(out/family,'trades')
            self.assertEqual([int(r['id']) for r in rows],list(range(1,8)))
            self.assertEqual([int(r['local_timestamp'])-BASE for r in rows],[81,82,83,84,85,86,87])

    def test_window_warms_both_tickers_and_handles_late_trade(self):
        # 兩段 ticker 各自暖機，時間窗內狀態不同的列皆保留。
        old, new = make_pair(self.work,'bybit')
        for root, price in ((old,'10'),(new,'20')):
            rows = [bybit(1,'tickers',dict(symbol='BTCUSDT',lastPrice=price)),
                    bybit(5,'tickers',dict(symbol='BTCUSDT',markPrice='11')),
                    dict(trade('bybit',6,2),seq=6)]
            (root/'raw/1.jsonl').write_bytes(jsonl(dict(r,seq=i) for i,r in enumerate(rows,1)))
            m = json.loads((root/'manifest.json').read_text())
            (root/'manifest.json').write_text(json.dumps(dict(m,raw_records=3)))
        out = self.work/'warm'
        report = norm.replay(norm.mapper_for('bybit'),new,out,previous_input=old,
                             start=BASE+2000,end=BASE+6000,batch_size=1)
        self.assertEqual(report['status'],'complete')
        self.assertEqual([r['last_price'] for r in rows_for(out,'derivative_ticker')],['10','20'])
        self.assertEqual([r['id'] for r in rows_for(out,'trades')],['2'])

    def test_running_new_run_uses_only_sealed_data(self):
        # 新主管保有採集鎖，日期重播只用已固定的封段，合併後可查實際封段上限。
        old, new = make_pair(self.work,'upbit')
        manifest(new,'upbit',8,status='running',started_us=BASE+2000)
        (new/'_state').mkdir()
        with closing(sqlite3.connect(new/'_state/merge.sqlite')) as db:
            db.execute('CREATE TABLE segments(name,first_seq,last_seq)')
            db.execute("INSERT INTO segments VALUES ('1.jsonl',1,7)")
            db.execute('CREATE TABLE output(path,offset,written)')
            db.execute('INSERT INTO output VALUES (NULL,0,8)')
            db.commit()
        (new/'raw/8.jsonl.part').write_bytes(jsonl([trade('upbit',8)]))
        with (new/'.collector.lock').open('a') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX)
            with self.assertRaisesRegex(ValueError,'stop the collector'):
                norm.replay(norm.mapper_for('upbit'),new,self.work/'full',previous_input=old)
            report = norm.replay(norm.mapper_for('upbit'),new,self.work/'daily',previous_input=old,day='2024-01-01')
        self.assertEqual(report['inputs'][1]['sealed_through_seq'],7)
        self.assertEqual(len(rows_for(self.work/'daily','trades')),7)

    def test_binance_same_id_changed_price_and_distinct_trade_at_same_time(self):
        # 兩個來源各用自己的成交索引；只在其中一邊出現的 ID 或價量全部保留。
        old, new = [self.work / name for name in ('old', 'new')]
        for root, start, trades in ((old, 1, [(1,'10'), (2,'11'), (4,'14')]),
                                    (new, 2, [(2,'12'), (3,'13'), (4,'14')])):
            manifest(root, 'binance', len(trades), started_us=start)
            records = []
            for seq, (tid, price) in enumerate(trades, 1):
                data = dict(s='BTCUSDT', t=tid, p=price, q='1', m=False, T=MS)
                records.append(dict(seq=seq, kind='ws', exchange='binance', symbol='BTCUSDT', channel='trade',
                                    session='merged', raw=json.dumps(dict(stream='btcusdt@trade', data=data)),
                                    time_unit='ms', local_timestamp=BASE + seq + start))
            (root/'raw/1.jsonl').write_bytes(jsonl(records))
        report = norm.replay(norm.mapper_for('binance'), new, self.work/'out', previous_input=old)
        self.assertEqual([(r['id'], r['price']) for r in rows_for(self.work/'out', 'trades')],
                         [('1','10'), ('2','11'), ('4','14'), ('2','12'), ('3','13')])
        self.assertEqual(report['run_merge']['matched_rows'], 1)

    def test_each_depth_delta_uses_its_own_snapshot(self):
        # 新、舊來源都輸出自己的快照與後續增量。
        old,new = make_pair(self.work,'bybit')
        for root, bid in ((old,'10'),(new,'20')):
            book = dict(s='BTCUSDT',u=100,b=[[bid,'1']],a=[['30','1']])
            change = dict(s='BTCUSDT',u=101,b=[],a=[['30','2']])
            events = [bybit(3,'orderbook.50',book),bybit(5,'orderbook.50',change,'delta')]
            (root/'raw/1.jsonl').write_bytes(jsonl(dict(e,seq=i) for i,e in enumerate(events,1)))
            m = json.loads((root/'manifest.json').read_text())
            (root/'manifest.json').write_text(json.dumps(dict(m,raw_records=2)))
        out = self.work/'depth'
        report = norm.replay(norm.mapper_for('bybit'),new,out,previous_input=old)
        self.assertEqual(report['mapper_issues'],{})
        self.assertEqual([(r['bid_price'],r['ask_amount']) for r in rows_for(out,'quotes')],[('10','1'),('20','1'),('10','2'),('20','2')])

    def test_disjoint_runs_and_missing_end(self):
        # manifest 缺結束時間或生命週期不重疊時，仍依實際行情內容配對。
        old, new = make_pair(self.work, 'bybit')
        path = old / 'manifest.json'
        data = json.loads(path.read_text())
        del data['ended_us']
        for name, metadata in [('missing', data), ('disjoint', dict(data, ended_us=BASE+1000))]:
            path.write_text(json.dumps(metadata))
            report = norm.replay(norm.mapper_for('bybit'), new, self.work/name, previous_input=old)
            self.assertEqual(report['run_merge']['matched_rows'], 7)
            self.assertEqual(len(rows_for(self.work/name, 'trades')), 7)

    def test_liquidation_multiplicity_and_out_of_order_overlap(self):
        # 清算沒有 ID，逐份配對後，兩邊較大的出現次數與只在一側的事件均須保留。
        old, new = self.work/'old', self.work/'new'
        for root, start, times in ((old,1,[1,5,4,3,4,9]), (new,2,[8,4,3,3,2])):
            manifest(root, 'bybit', len(times), started_us=start)
            records = []
            for seq, time in enumerate(times, 1):
                item = dict(s='BTCUSDT', S='Buy', p='9.100', v='1', T=MS+time)
                records.append(bybit(seq, 'allLiquidation', [item]))
            (root/'raw/1.jsonl').write_bytes(jsonl(records))
        report = norm.replay(norm.mapper_for('bybit'), new, self.work/'out', previous_input=old, batch_size=1)
        rows = rows_for(self.work/'out', 'liquidations')
        self.assertEqual([int(row['timestamp']) - BASE for row in rows], [t*1000 for t in (1,2,3,3,4,4,5,8,9)])
        self.assertEqual(report['run_merge']['matched_rows'], 2)
        self.assertEqual(sum(report['rows'].values()), 9)

    def test_shared_day_disjoint_ranges_and_source_only_days(self):
        # 共用日期依事件先後串接，單側獨有的事件日及表頭照常發布。
        old, new = self.work/'old', self.work/'new'
        for root, start, offsets in ((old,1,[5,6,86400001]), (new,2,[3,4,172800001])):
            manifest(root, 'bybit', len(offsets), started_us=start)
            (root/'raw/1.jsonl').write_bytes(jsonl(trade('bybit', i, t) for i, t in enumerate(offsets, 1)))
        out = self.work/'out'
        report = norm.replay(norm.mapper_for('bybit'), new, out, previous_input=old)
        files = sorted(out.glob('bybit/trades/*.csv'))
        ids = []
        for file in files:
            with file.open() as stream:
                ids.append([int(row['id']) for row in csv.DictReader(stream)])
        self.assertEqual(ids, [[3,4,5,6], [86400001], [172800001]])
        self.assertEqual(len(list(out.glob('bybit/liquidations/*.csv'))), 3)
        self.assertEqual(report['run_merge']['output_rows'], 6)
        self.assertEqual(report['run_merge']['matched_rows'], 0)
        self.assertEqual(list(out.glob('tmp*')), [])

    def test_one_source_missing_records_other_source_fills_in(self):
        # 舊來源缺行時另一側的有效列補回輸出，報告保留原始缺口。
        old, new = make_pair(self.work, 'upbit')
        (old/'raw/1.jsonl').write_bytes(jsonl([trade('upbit', 1), b'{', trade('upbit', 3)]))
        with self.assertLogs('market-data', level='WARNING'):
            report = norm.replay(norm.mapper_for('upbit'), new, self.work/'out', previous_input=old)
        self.assertEqual(report['status'], 'completed_with_warnings')
        self.assertEqual([int(r['id']) for r in rows_for(self.work/'out', 'trades')], list(range(1,8)))
        self.assertEqual(report['run_merge']['matched_rows'], 2)
        self.assertTrue(any(w['reason'] == 'sequence gap' for w in report['recovery_warnings']))

    def test_default_overlap_guard_and_wrong_source(self):
        # 只有顯式交接才可接受重疊，次序錯誤或重複來源在建立輸出前拒絕。
        old,new = make_pair(self.work,'upbit')
        pair = self.work/'pair'
        pair.mkdir()
        (pair/'old').symlink_to(old,target_is_directory=True)
        (pair/'new').symlink_to(new,target_is_directory=True)
        out = self.work/'out'
        for source,kwargs,expected in ((pair,{},'overlapping'),(old,dict(previous_input=new),'earlier'),
                                       (new,dict(previous_input=new),'distinct')):
            with self.assertRaisesRegex(ValueError,expected):
                norm.replay(norm.mapper_for('upbit'),source,out,**kwargs)
            self.assertFalse(out.exists())
