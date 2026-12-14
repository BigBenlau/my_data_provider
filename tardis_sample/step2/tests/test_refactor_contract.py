"""八組跨階段事故與反向案例，使用隔離的正式 SQLite、封段和 CLI 資料。"""
from contextlib import closing
from importlib import import_module
import json
from pathlib import Path
import tempfile
import unittest

from review import reproduce as cases

books = import_module('02_normalize_tardis.mappers.binance')


def change(a, b, extra=False):
    # 可加入不影響最佳價的次檔，驗證兩條分支比較整個受影響範圍。
    data = json.loads(cases.delta(a,b,1)['raw'])['data']
    if extra:
        data['b'].append(['98','12'])
    return data


class RefactorContracts(unittest.TestCase):
    def setUp(self):
        # 全部案例使用不存在的資料目錄。
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()

    def test_forks(self):
        # 一席或多席都須與無分岔對照完全匹配。
        result = cases.forks(self.root)
        for name in ('fork','fork_2'):
            self.assertEqual(result[name]['bid_amount'], ['100','110','130','150','170'])
            self.assertFalse(result[name]['issues'])
            self.assertEqual(result[name]['proof'], [(100,130)])
            self.assertEqual(result[name]['protection'], 1)
        self.assertEqual(result['vs_control'],dict(local=5,control=5,matched=5))

    def test_branch_order_and_snapshot_buffer(self):
        # 第一條已接合的鏈優先，兩種抵達順序在共同後繼匯合。
        snap = dict(lastUpdateId=100,bids=[['99','8']],asks=[['101','3']])
        for x,y in ((110,115),(115,110)):
            for buffered in (True,False):
                book = books.Book(cases.MARKET)
                if not buffered:
                    book.snapshot(snap,1,'ms')
                rows = [book.update(change(a,b),i,'ms') for i,(a,b) in enumerate(
                    [(99,100),(100,x),(100,y),(x,130),(y,130),(130,150)])]
                if buffered:
                    self.assertEqual(book.snapshot(snap,7,'ms')['bid_amount'],150)
                else:
                    self.assertEqual([row['bid_amount'] for row in rows if row], [100,x,130,150])
                self.assertEqual(book.last,150)

    def test_fork_conflict_below_best(self):
        # 一檔看似相同但次檔不同，必須重取快照才能繼續。
        engine = books.BookEngine(cases.MARKET)
        engine.begin(1)
        snap = dict(lastUpdateId=100,bids=[['99','8']],asks=[['101','3']])
        engine.snapshot(snap,1,'ms',1)
        for a,b in [(99,100),(100,110),(100,115),(110,130),(115,130)]:
            row = engine.update(change(a,b,b==115),2,'ms')
            if b>=115:
                self.assertIsNone(row)
        self.assertEqual(engine.issue,'branch_conflict')
        self.assertIsNone(engine.update(change(130,150),3,'ms'))
        engine.begin(2)
        engine.snapshot(dict(snap,lastUpdateId=150),4,'ms',2)
        self.assertEqual(engine.update(change(150,170),5,'ms')['bid_amount'],170)

    def test_lease(self):
        # 舊席位不會把新席獨有商品送進 REST worker。
        self.assertEqual(cases.lease(self.root),dict(claimed=None))

    def test_job_filter_precedes_limit_and_shared_charge(self):
        # 過百舊任務在合法任務前到期，查詢仍應找到唯一可領者。
        path = self.root/'quota.sqlite'
        with closing(cases.RestSchedule(path,cases.config(channel='openInterest'))) as a:
            with a.db:
                a.db.execute("UPDATE jobs SET due=CASE WHEN symbol='' THEN NULL ELSE 2 END")
                a.db.executemany("INSERT INTO jobs VALUES(?,?,'ETH','openInterest',1,1,NULL,0,NULL,0)",
                                 [(str(i),cases.MARKET) for i in range(150)])
            job = a.claim('old')
            self.assertEqual(job['symbol'], cases.SYMBOL)
            self.assertIsNone(a.claim('old'))
            self.assertEqual(a.db.execute('SELECT count(*) FROM usage').fetchone()[0],1)
            with a.db:
                a.db.execute('UPDATE jobs SET lease=0 WHERE id=?',(job['id'],))
            self.assertNotEqual(a.claim('new')['request_id'],job['request_id'])
            a.finish('old',job,True)
            self.assertEqual(a.db.execute('SELECT owner FROM jobs WHERE id=?',(job['id'],)).fetchone()[0],'new')

    def test_overlap(self):
        # 已驗證的兩份運行中前綴相交，普通多批次模式須拒絕。
        result = cases.overlap(self.root)
        self.assertEqual(result['one']['rows'],2)
        self.assertIn('overlapping',result['both'])

    def test_half_open_inputs(self):
        # 包含式舊右界加一微秒，明確右界優先。
        for left,valid in [({'ended_us':99},True),({'ended_us':100},False),
                           ({'status':'running','verified_receive_through_us':90},False),
                           ({'capture_end_us_exclusive':100,'ended_us':110},True),({},False)]:
            with closing(cases.sqlite3.connect(':memory:')) as db:
                journal = cases.norm.ReplayJournal(db)
                runs = [('a',dict(left,started_us=1)),('b',dict(started_us=100,ended_us=120))]
                if valid:
                    journal.plan(runs)
                else:
                    with self.assertRaises(ValueError):
                        journal.plan(runs)

    def test_revision(self):
        # Binance 的昨日成交不能採用其他交易所的歷史報告。
        result = cases.revision(self.root)
        self.assertEqual((result['status'],result['revision_pairs']),('needs_local_history',[]))

    def test_csv_check(self):
        # 兩列成交只保留一列、空檔與格式異常必須隔離。
        result = cases.csv_check(self.root)
        self.assertEqual(result['valid']['observed'],2)
        for name in ('truncated','zero','extra','time'):
            self.assertEqual(result[name]['assessment'],'invalid_input',name)
            self.assertEqual(result[name]['invalid'],1)

    def test_csv_corruption_and_strict(self):
        # 參考壓縮檔截斷時仍有診斷，嚴格模式以非零結束。
        import subprocess
        import sys
        import gzip
        cases.csv_check(self.root)
        ours = self.root/'ours'
        member = next(ours.glob('*/trades/*.csv'))
        member.write_bytes(member.read_bytes().replace(b'bad',str(cases.MID+1000).encode()))
        path = cases.csv_file(self.root/'ref',cases.MARKET,'trades','2024-01-02',cases.SYMBOL,[])
        path.write_bytes(path.read_bytes()[:-4])
        dest = self.root/'strict'
        result = subprocess.run([sys.executable,'-B',cases.compare.__file__,'--strict','--ours',ours,
                                 '--tardis',self.root/'ref','--date',cases.DATE,'--output',dest],capture_output=True)
        self.assertNotEqual(result.returncode,0)
        report = cases.read(dest/'comparison.json')
        self.assertEqual(report['invalid_pairs'],1)
        self.assertEqual(report['results'][0]['diagnostics'][0]['side'],'tardis')
        with gzip.open(path,'wt') as f:
            f.write(member.read_text().splitlines()[0]+'\n')
        for value in ('short','nan','empty'):
            data = member.read_text().splitlines()
            if value=='short':
                data[1] = data[1].rsplit(',',1)[0]
            elif value=='nan':
                data[1] = data[1].replace('100.000001','NaN')
            else:
                data[1] = data[1].replace(',buy,',',,').replace(',sell,',',,')
            path.write_bytes(gzip.compress(('\n'.join(data)+'\n').encode()))
            r = cases.compare.compare(ours,self.root/'ref',self.root/value,cases.MID,cases.END)
            self.assertEqual(r['invalid_pairs'],1,value)

    def test_settings_change(self):
        # 新增 ETH 後舊序號只能看見 BTC，包含參考側分母。
        r = cases.settings_change(self.root)
        self.assertEqual(r['before'],r['after'])
        self.assertEqual(r['after']['reference'],1)

    def test_legacy(self):
        # 舊版請求開始事件與原始世代須通過整理及重播。
        r = cases.legacy(self.root)
        self.assertEqual(r['input']['quotes'],3)
        self.assertEqual(r['input'],r['history'])

    def test_late(self):
        # 預設舊排程維持首版，最新與釘選版共用正式收據。
        r = cases.late(self.root)
        self.assertEqual(r['first']['rows'],1)
        self.assertEqual(r['rerun'],dict(latest=2,selected=1,rows=1))
        src = self.root/'merged/binance'
        for idx,(kwargs,n) in enumerate([({'as_of':'latest'},2),({'as_of_seq':1},1),({'as_of_seq':2},2)]):
            report = cases.norm.replay(cases.norm.mapper_for('binance'),src,self.root/f'v{idx}',
                                       start=cases.MID,end=cases.END,**kwargs)
            self.assertEqual(sum(report['rows'].values()),n)
            self.assertEqual(report['inputs'][0]['sealed_through_seq'],n)
        for kwargs in ({'as_of_seq':3},{'as_of_seq':1,'as_of':'latest'},{'as_of_seq':0},{'as_of':'future'}):
            with self.assertRaises(ValueError):
                cases.norm.replay(cases.norm.mapper_for('binance'),src,self.root/'invalid',end=cases.END,**kwargs)
        with self.assertRaises(ValueError):
            cases.norm.replay(cases.norm.mapper_for('binance'),src,self.root/'early',end=cases.END+100000000,as_of_seq=1)

    def test_checksummed_delivery(self):
        # 相同寬度與列數的修改仍會因摘要不同失敗，未發生清算的表頭也有收據。
        result = cases.csv_check(self.root)
        self.assertEqual(result['price']['assessment'],'invalid_input')
        meta = cases.read(self.root/'ours/normalization_report.json')
        self.assertEqual(len(meta['csv_receipts']),5)
        self.assertEqual(sum(v['rows'] for v in meta['csv_receipts'].values()),2)
        self.assertEqual(len([v for v in meta['csv_receipts'].values() if v['rows']==0]),4)

    def test_portable_archive_and_cli(self):
        # 可攜歸檔不依賴工作庫或目前批次，原生配置與程式指紋仍可查證。
        import shutil
        import subprocess
        import sys
        _,src = cases.first_trade(self.root)
        dest = self.root/'backup'
        shutil.copytree(src/'archive',dest/'archive')
        shutil.copyfile(src/'manifest.json',dest/'manifest.json')
        out = self.root/'csv'
        script = Path(cases.norm.__file__).with_name('02_normalize_tardis.py')
        args = [sys.executable,'-B',script,'--input',dest,'--output',out,'--exchange','binance','--as-of-seq','1']
        self.assertNotEqual(subprocess.run(args+['--as-of','latest'],capture_output=True).returncode,0)
        subprocess.run(args,check=True,capture_output=True)
        meta = cases.read(out/'normalization_report.json')
        src = meta['inputs'][0]
        self.assertEqual(src['as_of_mode'],'sequence')
        self.assertEqual(src['configuration_history']['status'],'verified')
        self.assertIn('code_hash',src['configuration_history']['cohorts'][0]['identity'])
        self.assertEqual(src['source_intervals'][0]['channel'],'trade')

    def test_configured_intervals(self):
        # 同一商品中途停收不能併為整段，快照與深度要同時生效。
        key = cases.MARKET,'quotes',cases.SYMBOL
        rows = [dict(exchange=key[0],type=key[1],symbol=key[2],channel=channel,from_us=a,
                     to_us_exclusive=b,role='required') for channel,a,b in
                [('depth@0ms',1,8),('depthSnapshot',2,5),('depthSnapshot',6,10)]]
        scope = cases.compare.Scope(dict(inputs=[dict(source_intervals=rows)]),{},{},0,10)
        self.assertEqual(scope.intervals(key,0,10),[[2,5],[6,8]])

    def test_daily_paths_and_ambiguity(self):
        # 舊版日期在 family 後，新版日期在 family 前。兩版同時存在須明確選定。
        report = dict(status='complete',family='binance',utc_date=cases.DATE,inputs=[])
        for name in ('merged/binance/2024-01-01','daily/2024-01-01/binance'):
            folder = self.root/name
            folder.mkdir(parents=True)
            cases.publish(folder/'normalization_report.json',report)
            if name.startswith('merged'):
                self.assertEqual(cases.compare.daily_ours(cases.DATE,'binance',self.root),folder)
        with self.assertRaises(ValueError):
            cases.compare.daily_ours(cases.DATE,'binance',self.root)
        cases.publish(folder/'normalization_report.json',dict(report,family='bybit'))
        with self.assertRaises(ValueError):
            cases.compare.daily_ours(cases.DATE,'binance',self.root)

    def test_dual_coverage(self):
        # 同一成交 ID 內容不同，分開計算 ID、內容與本地方向的覆蓋。
        pair = dict(exchange='bybit',type='trades',shared_trade_ids=2,ids_with_matching_content=1,
                    only_ours_ids=2,only_tardis_ids=0,assessment='compared',missing_reference_receive_dates=[],
                    ours=dict(rows=4,exists=True),tardis=dict(rows=2,exists=True))
        stats, = cases.compare.aggregate([pair])
        self.assertEqual((stats['local'],stats['reference'],stats['matched']),(4,2,2))
        self.assertEqual((stats['local_coverage'],stats['reference_coverage'],stats['content_agreement']),(0.5,1,0.5))

    def test_configurable_probe(self):
        # 僅指定現貨一檔可獲靜默探測待遇，預設維持 GRT。
        quiet = import_module('01_collector.runtime.network.quiet_quote')
        self.assertEqual(quiet.probe_feed({}),quiet.FEED)
        cfg = dict(redundancy=dict(quiet_quote_symbol='BTCUSDT'))
        self.assertEqual(quiet.probe_feed(cfg),'binance/BTCUSDT/bookTicker')
        self.assertIsNone(quiet.probe_feed(dict(quiet_quote_symbol=None)))

    def test_new_cli_and_exchange_identity(self):
        # 舊版與新版路徑解析均由 02 報告中的交易所及事件時窗確定。
        from types import SimpleNamespace
        import subprocess
        import sys
        cli = import_module('02_normalize_tardis.replay_cli')
        args = SimpleNamespace(batch='new',date=cases.DATE)
        self.assertEqual(cli.output_paths(args,['binance'])[0].parts[-5:],
                         ('output','new','daily',cases.DATE,'binance'))
        folder = self.root/'batch/daily'/cases.DATE/'binance'
        cases.raw_fixture(self.root/'input',[cases.trade(1,1000)],cases.config())
        cases.window(self.root/'input',folder)
        command = [sys.executable,'-B',cases.compare.__file__,'--date',cases.DATE,'--tardis',folder,
                   '--output',self.root/'out','--jobs','1']
        wrong = subprocess.run(command+['--ours',folder,'--exchange','bybit'],capture_output=True)
        self.assertNotEqual(wrong.returncode,0)
        subprocess.run(command+['--normalized-root',self.root,'--exchange','binance'],check=True,capture_output=True)
        r = cases.read(self.root/'out/comparison.json')
        self.assertEqual(r['results'][0]['shared_trade_ids'],1)
        self.assertIn('quality',r)
        self.assertIn('03_compare/engine.py',r['implementation_sha256'])

    def test_stage_dependencies(self):
        # 正式模組頂層匯入應能拓撲排序，共用契約亦不可依賴任何階段。
        import ast
        from graphlib import TopologicalSorter
        from importlib.util import resolve_name
        graph = TopologicalSorter()
        for stage in ('01_collector','02_normalize_tardis','03_compare','common','raw_history'):
            for path in (cases.ROOT/stage).rglob('*.py'):
                if set(path.parts)&{'tests','output'}:
                    continue
                parts = path.relative_to(cases.ROOT).with_suffix('').parts
                name = '.'.join(parts)
                for item in ast.parse(path.read_text()).body:
                    if not isinstance(item,ast.ImportFrom):
                        continue
                    dep = resolve_name('.'*item.level+(item.module or ''),'.'.join(parts[:-1]))
                    graph.add(name,dep)
                    if stage=='common':
                        self.assertFalse(dep.startswith(('01_collector','02_normalize_tardis','03_compare')))
        self.assertGreater(len(list(graph.static_order())),80)

    def test_revisions_in_one_extra_pass(self):
        # 三個事件日共用一次額外重播，逐日與獨立完整暖機結果核對。
        from unittest.mock import patch
        from bench_pipeline import feed_record
        reader = import_module('02_normalize_tardis.replay_input').RunReader
        records = [feed_record('publicTrade',i,9) for i in range(9)]
        cfg = cases.old.group_config('bybit',settings=dict(tokens=['BTC'],markets={'bybit':['publicTrade']}))
        src = self.root/'input'
        cases.raw_fixture(src,records,cfg)
        mapper = cases.norm.mapper_for('bybit')
        reads = []
        original = reader.records
        def counted(instance):
            # 直接量度原文迭代次數。
            for row in original(instance):
                reads.append(row['seq'])
                yield row
        with patch.object(reader,'records',counted):
            out = self.root/'main'
            r = cases.norm.replay(mapper,src,out,day='2024-01-04')
        self.assertEqual(len(reads),18)
        self.assertEqual(len(r['revisions']),3)
        for day,rel in r['revisions'].items():
            single = cases.norm.replay(mapper,src,self.root/day,day=day)
            revised = cases.read(out/rel/'normalization_report.json')
            for key in ('rows','timestamp_ranges','raw_source_counts','late_event_days','csv_receipts','inputs','mapper_issues'):
                self.assertEqual(single[key],revised[key],key)

    def test_large_warning_sidecar(self):
        # 完整附檔與摘要總數一致，首尾皆能定位，對帳不依賴載入全部明細。
        from unittest.mock import patch
        from common.contracts import digest
        with closing(cases.sqlite3.connect(':memory:')) as db, patch.object(cases.LOG,'warning'):
            journal = cases.norm.ReplayJournal(db)
            journal.plan([])
            for seq in range(1200):
                journal.append(dict(seq=seq,reason='sequence gap',first_seq=seq,last_seq=seq))
            path = self.root/'normalization_report.json'
            journal.publish(path,dict(status='completed_with_warnings',warning_count=1200))
        r = cases.read(path)
        self.assertLess(len(r['recovery_warnings']),1200)
        detail = self.root/r['warning_detail']['path']
        self.assertEqual(digest(detail),r['warning_detail']['sha256'])
        self.assertEqual([json.loads(row)['seq'] for row in detail.read_text().splitlines()],list(range(1200)))
        upstream = cases.compare.upstream_summary(r,self.root)
        self.assertEqual(upstream['missing_sequence_records'],1200)
        self.assertEqual(upstream['warning_reasons']['sequence gap'],1200)
        history = import_module('raw_history.lib.output')
        self.assertEqual(sum(1 for _ in history.replay_warnings(self.root,r)),1200)
        detail.write_bytes(detail.read_bytes()[:-5])
        with self.assertRaises(ValueError):
            list(history.replay_warnings(self.root,r))
        with self.assertRaises(ValueError):
            cases.compare.upstream_summary(r,self.root)

    def test_incremental_reference_and_strict_evidence(self):
        # 冷、熱與僅換一個檔案時的實際重讀量，以及沒有歷史證據時的嚴格判定。
        ours,ref = self.root/'ours',self.root/'ref'
        cases.raw_fixture(self.root/'input',[cases.trade(1,1000)],cases.config())
        cases.window(self.root/'input',ours)
        files = [cases.csv_file(ref,cases.MARKET,'trades',day,cases.SYMBOL,[])
                 for day in ('2024-01-01','2024-01-02')]
        def run(label):
            # 共用同一個索引，輸出分開。
            return cases.compare.compare(ours,ref,self.root/label,cases.MID,cases.END)
        cold,hot = run('cold'),run('hot')
        self.assertEqual(cold['results'],hot['results'])
        self.assertEqual(cold['reference_index'],dict(hits=0,scanned=2))
        self.assertEqual(hot['reference_index'],dict(hits=2,scanned=0))
        files[0].write_bytes(files[0].read_bytes())
        changed = run('changed')
        self.assertEqual(changed['results'],hot['results'])
        self.assertEqual(changed['reference_index'],dict(hits=1,scanned=1))
        upstream = dict(status='complete',csv_integrity='receipts',contract_version=1,
                        quality=dict(configuration_evidence=['verified'],accepted_scope='replayed_window'))
        pair = dict(assessment='compared',ours={},tardis={})
        report = dict(results=[pair],upstream=upstream)
        self.assertFalse(cases.compare.strict_failures(report))
        upstream['quality']['configuration_evidence'] = ['legacy_unverified']
        self.assertTrue(cases.compare.strict_failures(report))
        upstream['quality']['configuration_evidence'] = ['verified']
        pair['ours']['ids_with_conflicting_content'] = 1
        self.assertTrue(cases.compare.strict_failures(report))

    def test_binance_text_and_encoded_decimal(self):
        # 相同成交分別以 JSON 文字、舊式 base64 位元組交付，確保小數不經二進位浮點數。
        import base64
        from decimal import Decimal
        template = cases.trade(1,1000)
        raw = json.loads(template['raw'])
        raw['data']['p'] = 'price_placeholder'
        payload = json.dumps(raw).replace('"price_placeholder"','100.999999999999999999')
        for encoded in (False,True):
            record = dict(template,raw=payload)
            if encoded:
                record.update(encoding='base64',raw=base64.b64encode(payload.encode()).decode())
            with closing(cases.sqlite3.connect(':memory:')) as db:
                mapper = books.Mapper(db)
                (target,row), = mapper.consume(record)
                self.assertEqual((target,row['price']),('trades',Decimal('100.999999999999999999')))
                self.assertEqual(mapper.consume(dict(record,raw='{',encoding=None)),[])
                self.assertEqual(mapper.issues['invalid_payload'],1)
