"""以正式重播、歸檔與對帳入口驗收跨階段來源身分、品質及耐久進度。"""
from contextlib import closing, redirect_stdout
from datetime import date
import csv
import gzip
import hashlib
from importlib import import_module
import json
from pathlib import Path
import shutil
from io import StringIO
from types import SimpleNamespace
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch
from common import atomic_json
from test_channel_archive import DAY,archive,capture,csv_bytes,merge,norm,old,ready
from test_pipeline_boundaries import MID,compare,csv_file,raw_fixture


def as_historical_channels(root):
    # 重建先前每頻道分卷的測試備份，沿用已提交封段的原始行與來源摘要。
    folder = root/'archive'
    path, = folder.glob('*.jsonl.gz')
    with gzip.open(path,'rb') as handle:
        lines = list(handle)
    path.unlink()
    with closing(sqlite3.connect(folder/'catalog.sqlite')) as db, db:
        source, = db.execute('SELECT name FROM sources').fetchone()
        db.executescript('DELETE FROM members; DROP TABLE member_feeds; DROP TABLE days; '
                         'CREATE TABLE parts(path TEXT PRIMARY KEY,market,channel); '
                         'CREATE TABLE member_symbols(path,start,symbol,first,last);')
        for line in lines:
            row = json.loads(line)
            name = f"{row['exchange']}_{row['channel']}_2024-01-01_p001.jsonl.gz"
            encoded = gzip.compress(line, mtime=0)
            (folder/name).write_bytes(encoded)
            db.execute('INSERT INTO parts VALUES(?,?,?)', (name,row['exchange'],row['channel']))
            db.execute('INSERT INTO members VALUES(?,?,?,?,?,?,?)',
                       (source,name,0,len(encoded),1,hashlib.sha256(line).hexdigest(),hashlib.sha256(encoded).hexdigest()))
            db.execute('INSERT INTO member_symbols VALUES(?,?,?,?,?)', (name,0,row['symbol'],row['seq'],row['seq']))
    path = root/'manifest.json'
    atomic_json(path,dict(json.loads(path.read_bytes()),archive_layout_version=1))


class IntegrityTests(unittest.TestCase):
    def setUp(self):
        # 每個案例在獨立目錄建立真實格式的 SQLite、JSONL 與 CSV。
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.mapper = norm.mapper_for('binance')

    def fixed(self, path, number=1):
        # 寫入一個非空席和一個靜默席，建立已驗收的 channel 備份。
        capture.initialize_run(path,old.config())
        ready(path,'A',[old.event(number=number,local=MID)],DAY+60)
        ready(path,'B',[],DAY+60)
        merge.merge_once(path,finalize=True)

    def test_swapped_archive_in_all_replay_modes(self):
        # 同交易所、同筆數仍拒絕錯誤身分，兩邊的交接輸入都在建立輸出前檢查。
        a,b = self.root/'a',self.root/'b'
        self.fixed(a)
        self.fixed(b,2)
        metapath = a/'manifest.json'
        meta = json.loads(metapath.read_bytes())
        atomic_json(metapath,dict(meta,run_id='wrong'))
        for index,(root,previous,recover) in enumerate([(a,None,False),(a,None,True),(b,a,False),(a,b,True)]):
            out = self.root/f'out{index}'
            with self.assertRaisesRegex(ValueError,'run_id mismatch'):
                norm.replay(self.mapper,root,out,previous_input=previous,recover=recover)
            self.assertFalse(out.exists())
        atomic_json(metapath,meta)
        with closing(sqlite3.connect(a/'archive/catalog.sqlite')) as db, db:
            db.execute('DELETE FROM identity')
        with self.assertRaisesRegex(ValueError,'run_id mismatch'):
            norm.replay(self.mapper,a,self.root/'no-identity')

    def test_catalog_and_member_recovered_from_bound_mirror(self):
        # 在沒有熱盤合併索引的還原目錄，能靠相符冷目錄發現封段，兩側損壞則記錄缺序。
        hot,remote = self.root/'hot',self.root/'cold'
        capture.initialize_run(hot,old.config())
        ready(hot,'A',[old.event(local=MID)],DAY+60)
        ready(hot,'B',[],DAY+60)
        merge.merge_once(hot,finalize=True)
        shutil.copytree(hot/'archive',remote/'archive')
        shutil.copy2(hot/'manifest.json',remote/'manifest.json')
        atomic_json(hot/'_state/cold.json',{'volume_id':'fixture'})
        with patch('common.segments.volume',return_value=remote):
            baseline = self.root/'baseline'
            norm.replay(self.mapper,hot,baseline)
            clone = self.root/'portable'
            (clone/'_state').mkdir(parents=True)
            shutil.copy2(hot/'manifest.json',clone/'manifest.json')
            shutil.copy2(hot/'_state/cold.json',clone/'_state/cold.json')
            for case in ('absent','corrupt'):
                if case=='corrupt':
                    (clone/'archive').mkdir()
                    (clone/'archive/catalog.sqlite').write_bytes(b'x'*120)
                out = self.root/case
                recovered = norm.replay(self.mapper,clone,out)
                self.assertEqual(csv_bytes(out),csv_bytes(baseline))
                self.assertEqual(recovered['inputs'][0]['archive_identity'],'verified_cold')
                reasons = [w['reason'] for w in recovered['recovery_warnings']]
                self.assertIn('catalog_recovered_from_cold',reasons)
                self.assertIn('recovered_from_cold',reasons)
                self.assertNotIn('sequence gap',reasons)
            next((hot/'archive').rglob('*.gz')).unlink()
            with closing(sqlite3.connect(remote/'archive/catalog.sqlite')) as db, db:
                db.execute("UPDATE members SET compressed_digest='wrong'")
            bad = norm.replay(self.mapper,hot,self.root/'invalid')
            self.assertEqual(bad['raw_records'],0)
            self.assertIn('sequence gap',[w['reason'] for w in bad['recovery_warnings']])
            self.assertNotIn('recovered_from_cold',[w['reason'] for w in bad['recovery_warnings']])

    def test_trade_variants_in_one_run_and_across_handover(self):
        # 接收時間、數值格式與毫微秒單位不造成假衝突；每個真實版本均可追溯。
        def trade(price, local, unit='ms'):
            # 所有版本都屬於同一 ID 和原生事件時刻。
            record = old.event(local=local)
            msg = json.loads(record['raw'])
            msg['data'].update(T=DAY*(1000 if unit=='ms' else 1000000),p=price)
            return dict(record,raw=json.dumps(msg),time_unit=unit)
        a,b = self.root/'a',self.root/'b'
        for root,records in [(a,[trade('100',MID),trade('101',MID+1),trade('101.00',MID+2,'us')]),
                             (b,[trade('100.0',MID+5),trade('102',MID+6)])]:
            raw_fixture(root,records,old.config())
            path = root/'manifest.json'
            atomic_json(path,dict(json.loads(path.read_bytes()),run_id=root.name))
        for root,previous,count,conflicts in [(a,None,2,1),(b,a,3,2)]:
            output = self.root/f'c{count}'
            result = norm.replay(self.mapper,root,output,previous_input=previous,batch_size=1)
            self.assertEqual(result['mapper_issues'],{'duplicate_trades':1,'trade_id_conflict':conflicts})
            self.assertEqual(result['status'],'completed_with_warnings')
            with next(output.glob('*/trades/*.csv')).open() as f:
                self.assertEqual(sorted(r['price'] for r in csv.DictReader(f)),['100','101','102'][:count])
            warnings = [w for w in result['recovery_warnings'] if w['reason']=='trade_id_conflict']
            self.assertEqual([w['changed_fields'] for w in warnings],[['price']]*conflicts)
            self.assertEqual((warnings[-1]['current']['run_id'],warnings[-1]['current']['seq']),(root.name,2))
            self.assertEqual(warnings[-1]['previous']['run_id'],'a')
            if previous:
                self.assertEqual(result['run_merge']['matched_rows'],1)

    def test_stop_time_is_exclusive_and_independent_of_archive_time(self):
        # 模擬舊 worker 先停、新 run 接手，再回頭 finalize；安靜席位的較晚停收亦納入。
        runs = self.root/'runs'
        a,b = runs/'a',runs/'b'
        capture.initialize_run(a,old.config())
        meta = json.loads((a/'manifest.json').read_bytes())
        atomic_json(a/'manifest.json',dict(meta,started_us=MID))
        for slot,offset in [('A',2),('B',10)]:
            ready(a,slot,[old.event(local=MID+1)] if slot=='A' else [],DAY+1)
            p = a/'workers'/slot/'sealed.json'
            atomic_json(p,dict(json.loads(p.read_bytes()),run_id=meta['run_id'],capture_end_us_exclusive=MID+offset))
        merge.merge_once(a,finalize=True)
        result = json.loads((a/'manifest.json').read_bytes())
        self.assertEqual((result['ended_us'],result['capture_end_us_exclusive']),(MID+9,MID+10))
        self.assertGreater(result['finalized_us'],result['capture_end_us_exclusive'])
        raw_fixture(b,[old.event(number=2,local=MID+11)],old.config())
        p = b/'manifest.json'
        atomic_json(p,dict(json.loads(p.read_bytes()),started_us=MID+10))
        joined = norm.replay(self.mapper,runs,self.root/'joined')
        self.assertEqual(joined['raw_records'],2)
        self.assertEqual(joined['inputs'][0]['capture_end_basis'],'worker_capture_stop')
        atomic_json(p,dict(json.loads(p.read_bytes()),started_us=MID+9))
        with self.assertRaisesRegex(ValueError,'overlapping'):
            norm.replay(self.mapper,runs,self.root/'overlap')
        legacy = dict(result,ended_us=result['finalized_us'])
        for key in ('capture_end_us_exclusive','capture_end_basis','finalized_us'):
            legacy.pop(key)
        atomic_json(a/'manifest.json',legacy)
        for slot in ('A','B'):
            p = a/'workers'/slot/'sealed.json'
            m = json.loads(p.read_bytes())
            m.pop('capture_end_us_exclusive')
            m.pop('run_id')
            atomic_json(p,m)
        r = norm.replay(self.mapper,a,self.root/'old-bounds')['inputs'][0]
        self.assertEqual((r['capture_end_us_exclusive'],r['capture_end_basis']),(MID+1000001,'legacy_stopped_markers'))

    def test_index_scan_persists_and_skips_newer_head(self):
        # 每次開新 MergeStore 模擬 cron。首兩頁只有近期資料，尾端到期資料仍能被移走。
        run = self.root/'index'
        config = old.config()
        with closing(old.MergeStore(run,config)) as store:
            old.send(store,'A',[old.event(number=i,local=MID+i) for i in range(1,7)])
            with store.db:
                store.db.execute('UPDATE seen SET received=? WHERE seq<=4',(time.time_ns()//1000,))
                store.db.execute('UPDATE observations SET observed=1')
        pages = []
        for _ in range(3):
            with closing(old.MergeStore(run,config)) as store:
                pages.append(store.archive.scan_page(60,2))
        self.assertEqual([p['cursor'] for p in pages],[2,4,0])
        self.assertEqual([p['removed'] for p in pages],[0,0,2])
        with closing(old.MergeStore(run,config)) as store:
            self.assertEqual(store.db.execute('SELECT count(*) FROM archive.seen').fetchone()[0],2)
            with store.db:
                store.db.execute('UPDATE seen SET received=1')
            opts = dict(store.options,index_hot_seconds=60,archive_batch_size=1,index_maintenance_seconds=5)
            stats = store.archive.maintain(opts)
            self.assertEqual(stats['removed'],4)
            self.assertGreater(stats['pages'],1)
            self.assertTrue(stats['sweep_complete'])
            self.assertFalse(stats['backlog'])

    def series(self):
        # 兩個商品各有一筆成交，可驗證單一錯誤對全市場統計的影響。
        ours,ref = self.root/'ours',self.root/'ref'
        trade = dict(id='1',side='buy',price='1',amount='2',timestamp=MID,local_timestamp=MID)
        for root in (ours,ref):
            for symbol in ('BTC','ETH'):
                csv_file(root,'bybit','trades','2024-01-01',symbol,[trade])
        return ours,ref

    def test_status_provenance_and_input_replacement(self):
        # 假造相同 CSV 與不同 02 狀態，未完成、未知及處理中換版都無法發布對帳數字。
        ours,ref = self.series()
        path = ours/'normalization_report.json'
        for state in ('running','failed','future',None):
            atomic_json(path,dict(status=state))
            with self.assertRaisesRegex(ValueError,'normalization incomplete'):
                compare.compare(ours,ref,self.root/'rejected',MID,MID+1)
            self.assertFalse((self.root/'rejected').exists())
        path.unlink()
        with self.assertRaisesRegex(ValueError,'required'):
            compare.compare(ours,ref,self.root/'strict',MID,MID+1,require_normalization_report=True)
        legacy = compare.compare(ours,ref,self.root/'legacy',MID,MID+1)
        self.assertEqual(legacy['upstream']['status'],'legacy_unverified')
        item = dict(run_id='A',sealed_through_seq=7,observed_raw_records=5)
        msg = dict(status='completed_with_warnings',warning_count=2,start_us=MID,end_us=MID+5,inputs=[item],
                   recovery_warnings=[dict(reason='recovered_from_cold'),dict(reason='sequence gap',first_seq=3,last_seq=4)])
        atomic_json(path,msg)
        result = compare.compare(ours,ref,self.root/'ok',MID,MID+1,require_normalization_report=True)
        up = result['upstream']
        self.assertEqual((up['warning_count'],up['missing_sequence_records'],up['inputs'][0]['run_id']),(2,2,'A'))
        self.assertEqual((up['start_us'],up['end_us_exclusive'],result['effective_end_us_exclusive']),(MID,MID+5,MID+1))
        original = compare.day_results
        def swap(*args):
            # 模擬比對期間同一路徑被另一版 02 報告取代。
            atomic_json(path,dict(status='running'))
            return original(*args)
        with patch.object(compare,'day_results',side_effect=swap),self.assertRaisesRegex(ValueError,'changed'):
            compare.compare(ours,ref,self.root/'changed',MID,MID+1)
        self.assertFalse((self.root/'changed').exists())

    def test_row_identity_on_both_sides_and_reference_cache(self):
        # 先建立正確參考快取，再換為錯列；相同 ID、價量時間不能讓 BTC 假報 100%。
        ours,ref = self.series()
        cache = self.root/'cache.sqlite'
        compare.compare(ours,ref,self.root/'baseline',MID,MID+1,reference_index=cache)
        for root,side,field in [(ours,'ours','symbol'),(ref,'tardis','exchange')]:
            file = next(root.glob('*/trades/*_BTC.csv.gz'))
            good = file.read_bytes()
            with gzip.open(file,'rt') as f:
                records = list(csv.DictReader(f))
            with gzip.open(file,'wt',newline='') as f:
                writer = csv.DictWriter(f,fieldnames=records[0].keys())
                writer.writeheader()
                writer.writerow(records[0])
                writer.writerow(dict(records[0],**{field:'OTHER'},timestamp=MID+2))
            for i in (1,2):
                r = compare.compare(ours,ref,self.root/f'{side}{i}',MID,MID+1,reference_index=cache)
                bad,valid = r['results']
                self.assertEqual((bad['assessment'],bad['diagnostics'][0]['line'],bad['diagnostics'][0]['side']),
                                 ('invalid_input',3,side))
                self.assertEqual(valid['tardis_id_coverage'],1)
                totals = r['coverage_by_market_type'][0]
                self.assertEqual((totals['reference'],totals['matched'],totals['invalid_pairs']),(1,1,1))
            file.write_bytes(good)

    def test_named_raw_must_match_verified_source(self):
        # 同名同筆數 raw 置入不同成交，與收據不同的位元組絕不能冒充正確的 run。
        hot = self.root/'hot'
        self.fixed(hot,101)
        baseline = self.root/'baseline'
        norm.replay(self.mapper,hot,baseline)
        with closing(sqlite3.connect(hot/'archive/catalog.sqlite')) as db:
            name = db.execute('SELECT name FROM sources').fetchone()[0]
        path = hot/'raw'/name
        path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(json.dumps(dict(old.event(number=202,local=MID),seq=1))+'\n')
        out = self.root/'replayed'
        r = norm.replay(self.mapper,hot,out)
        self.assertEqual(csv_bytes(baseline),csv_bytes(out))
        self.assertIn('raw_receipt_mismatch',[w['reason'] for w in r['recovery_warnings']])

    def test_restore_using_receipt_and_member_on_separate_disks(self):
        # 熱目錄缺來源或全缺，冷盤只有目錄，熱盤仍有可驗證的分卷。
        hot,cold,clone = (self.root/p for p in ('hot','cold','clone'))
        self.fixed(hot,7)
        shutil.copytree(hot/'archive',clone/'archive')
        (clone/'_state').mkdir()
        shutil.copy2(hot/'manifest.json',clone/'manifest.json')
        atomic_json(clone/'_state/cold.json',{'volume_id':'fixture'})
        (cold/'archive').mkdir(parents=True)
        shutil.copy2(hot/'archive/catalog.sqlite',cold/'archive/catalog.sqlite')
        expected = self.root/'expected'
        norm.replay(self.mapper,hot,expected)
        with patch('common.segments.volume',return_value=cold):
            path = clone/'archive/catalog.sqlite'
            with closing(sqlite3.connect(path)) as db, db:
                db.execute('DELETE FROM sources')
            for label in ('incomplete','absent'):
                if label=='absent':
                    path.unlink()
                out = self.root/label
                r = norm.replay(self.mapper,clone,out)
                self.assertEqual(csv_bytes(out),csv_bytes(expected))
                self.assertEqual([w['reason'] for w in r['recovery_warnings']],['catalog_recovered_from_cold'])
            with closing(sqlite3.connect(cold/'archive/catalog.sqlite')) as db, db:
                db.execute("UPDATE members SET digest='wrong'")
            r = norm.replay(self.mapper,clone,self.root/'bad-digest')
            self.assertEqual(r['raw_records'],0)
            self.assertIn('sequence gap',[w['reason'] for w in r['recovery_warnings']])

    def test_marker_refused_before_cleanup_or_ingest(self):
        # 有身分的錯誤停收標記必須在合併及刪除前拒絕，單次與 finalize 都相同。
        run = self.root/'run'
        capture.initialize_run(run,old.config())
        part = ready(run,'A',[old.event()],time.time())
        ready(run,'B',[],time.time())
        p = run/'workers/A/sealed.json'
        orig = json.loads(p.read_bytes())
        for change in [dict(run_id='other'),dict(capture_end_us_exclusive=1)]:
            atomic_json(p,dict(orig,**change))
            for finalize in (False,True):
                with self.assertRaisesRegex(ValueError,'worker (stop marker run mismatch|capture end)'):
                    merge.merge_once(run,finalize=finalize)
                self.assertTrue(part.is_file() and part.with_suffix('.ready').is_file())
                self.assertFalse((run/'archive/catalog.sqlite').exists())

    def test_budgeted_page_reschedules_even_with_observations(self):
        # 到期觀察尚待彙總，單頁預算用完時仍有固定上界內的後續工作。
        run = self.root/'index'
        config = old.config()
        with closing(old.MergeStore(run,config)) as store:
            old.send(store,'A',[old.event(number=i,local=MID+i) for i in range(1,10)])
            with store.db:
                store.db.execute('UPDATE observations SET observed=1')
            opts = dict(store.options,index_hot_seconds=60,archive_batch_size=1,index_maintenance_seconds=1e-9)
            first = store.archive.maintain(opts)
            self.assertEqual((first['removed'],first['cursor'],first['upper_seq']),(1,1,9))
            self.assertFalse(first['sweep_complete'])
            self.assertTrue(first['backlog'])
        with closing(old.MergeStore(run,config)) as store:
            self.assertEqual(store.archive.maintain(opts)['cursor'],2)

    def test_bad_identity_without_timestamp_and_export(self):
        # 錯列同時缺時間時隔離該商品；參考快取、抽樣及完整匯出遵守同一條件。
        ours,ref = self.series()
        path = next(ref.glob('*/trades/*_BTC.csv.gz'))
        with gzip.open(path,'rt') as f:
            reader = csv.DictReader(f)
            fields,rows = reader.fieldnames,list(reader)
        with gzip.open(path,'wt',newline='') as f:
            writer = csv.DictWriter(f,fields)
            writer.writeheader()
            writer.writerow(dict(rows[0],symbol='OTHER',timestamp=''))
        result = compare.compare(ours,ref,self.root/'result',MID,MID+1)
        self.assertEqual([r['assessment'] for r in result['results']],['invalid_input','compared'])
        module = import_module('03_compare.export_pair_differences')
        args = SimpleNamespace(ours=ours,tardis=ref,market='bybit',channel='trades',symbol='BTC',date=date(2024,1,1),
                               start=str(MID),end=str(MID+1),reference_index=self.root/'.tardis-event-days.sqlite',
                               sample=1,output=None)
        with redirect_stdout(StringIO()) as stream:
            module.export(args)
        self.assertEqual(json.loads(stream.getvalue())['assessment'],'invalid_input')
        args.sample,args.output = None,self.root/'diff.gz'
        with self.assertRaises(compare.CsvIdentityError):
            module.export(args)
        self.assertFalse(args.output.exists())
        atomic_json(ours/'normalization_report.json',dict(status='complete',start_us=MID+1,end_us=MID+2))
        with self.assertRaisesRegex(ValueError,'no overlap'):
            module.export(args)
        with self.assertRaisesRegex(ValueError,'no overlap'):
            compare.compare(ours,ref,self.root/'none',MID,MID+1)
        self.assertFalse((self.root/'none').exists())

    def test_partial_member_catalog_and_orphaned_source_receipt(self):
        # 部分成員收據用冷目錄補齊，僅存熱成員收據時仍禁止來源不明的 raw。
        hot,remote = self.root/'hot',self.root/'remote'
        capture.initialize_run(hot,old.config())
        ready(hot,'A',[old.event(number=101,local=MID),old.event(channel='ticker',local=MID+1)],DAY+60)
        ready(hot,'B',[],DAY+60)
        merge.merge_once(hot,finalize=True)
        baseline = self.root/'baseline'
        norm.replay(self.mapper,hot,baseline)
        as_historical_channels(hot)
        self.assertEqual(norm.replay(self.mapper,hot,self.root/'legacy-channels')['raw_records'],2)
        self.assertEqual(csv_bytes(self.root/'legacy-channels'),csv_bytes(baseline))
        shutil.copytree(hot/'archive',remote/'archive')
        shutil.copy2(hot/'manifest.json',remote/'manifest.json')
        path = hot/'archive/catalog.sqlite'
        saved = path.read_bytes()
        with closing(sqlite3.connect(path)) as db, db:
            name = db.execute('SELECT name FROM sources').fetchone()[0]
            db.execute("DELETE FROM members WHERE path LIKE '%_trade_%'")
        marker = hot/'_state/cold.json'
        atomic_json(marker,{'volume_id':'fixture'})
        with patch('common.segments.volume',return_value=remote):
            out = self.root/'complete'
            r = norm.replay(self.mapper,hot,out)
            self.assertEqual((r['raw_records'],csv_bytes(out)),(2,csv_bytes(baseline)))
            self.assertIn('recovered_from_cold',[w['reason'] for w in r['recovery_warnings']])
        path.write_bytes(saved)
        marker.unlink()
        with closing(sqlite3.connect(path)) as db, db:
            db.execute('DELETE FROM sources')
        raw = hot/'raw'/name
        raw.parent.mkdir(parents=True,exist_ok=True)
        raw.write_text(json.dumps(dict(old.event(number=202,local=MID),seq=1))+'\n')
        out = self.root/'verified-members'
        r = norm.replay(self.mapper,hot,out)
        self.assertEqual((r['raw_records'],csv_bytes(out)),(2,csv_bytes(baseline)))
        self.assertIn('missing archive source receipt',[w['reason'] for w in r['recovery_warnings']])
        with closing(sqlite3.connect(path)) as db, db:
            db.execute('DELETE FROM members')
        r = norm.replay(self.mapper,hot,self.root/'missing')
        self.assertEqual(r['raw_records'],0)
        self.assertIn('sequence gap',[w['reason'] for w in r['recovery_warnings']])
