"""用真實封段及離線 Docker 替身驗證結案回收與跨批交接窗口。"""
from contextlib import closing
import gzip
from importlib import import_module
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch
import test_channel_archive as fixture

gc = import_module('01_collector.storage.archive.reclaim')
rotation = import_module('01_collector.deploy.rotate')
engine = rotation.engine
publish,read = rotation.publish,rotation.read


def finalized(root, first=1):
    # 使用正式 spool、封段、歸檔與結案入口，兩席包含同一筆成交及另一筆新成交。
    config = fixture.old.config()
    fixture.capture.initialize_run(root,config)
    run_id = read(root/'manifest.json')['run_id']
    for slot,numbers in [('A',(first,first+1)),('B',(first,))]:
        folder = root/'workers'/slot
        folder.mkdir(parents=True)
        spool = fixture.Spool(root/'_spool'/slot,config['redundancy'])
        for number in numbers:
            spool.emit(fixture.native(*fixture.MARKETS[0],number,fixture.DAY*10**6+number))
        spool.close()
        try:
            fixture.sealer.seal_worker(spool,folder,slot,spool.seq,fixture.DAY+60,True,run_id=run_id)
        finally:
            spool.close_database()
        receipt = next(folder.glob('*.ready'))
        publish(receipt,dict(read(receipt),closed=time.time()-301))
    fixture.merge.merge_once(root,finalize=True)
    return run_id


class ReclaimTests(unittest.TestCase):
    def setUp(self):
        # 每個破壞性故障演練只操作這次測試建立的採集批次。
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()/'run'
        self.run_id = finalized(self.root)
        self.db = self.root/gc.DATABASES[0]

    def test_reclaim_preserves_normalized_bytes_incidents_and_retries(self):
        # 校驗刪除前後的 02 成交輸出、舊缺口與衝突證據，重跑不會建回工作庫。
        root = self.root
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("INSERT INTO gaps VALUES('__merged__','feed',4,7,100,2)")
            db.execute("INSERT INTO conflicts VALUES('feed',100,1,2,'content_conflict')")
        mapper = fixture.norm.mapper_for('binance')
        before,after = root.parent/'before',root.parent/'after'
        fixture.norm.replay(mapper,root,before)
        files = {p:p.read_bytes() for p in (root/'archive').rglob('*') if p.is_file()}
        result = gc.reclaim(root)
        self.assertEqual((result['run_id'],result['raw_records']), (self.run_id,2))
        self.assertEqual(result['incidents']['counts'],dict(gaps=1,conflicts=1))
        lines = gzip.decompress((root/'_state/incidents.jsonl.gz').read_bytes()).splitlines()
        self.assertEqual([json.loads(line)['table'] for line in lines],['gaps','conflicts'])
        self.assertGreater(result['removed_bytes'],0)
        self.assertEqual(gc.reclaim(root),result)
        self.assertEqual(fixture.merge.merge_once(root,finalize=True)['verified_through_seq'],2)
        self.assertFalse(any((root/n).exists() for n in gc.DATABASES))
        self.assertEqual(files,{p:p.read_bytes() for p in files})
        fixture.norm.replay(mapper,root,after)
        self.assertTrue(fixture.csv_bytes(before))
        self.assertEqual(fixture.csv_bytes(before),fixture.csv_bytes(after))

    def test_reclaim_while_replacement_uses_transferred_schedule(self):
        # 首次交接後新席位持續使用舊排程庫，回收及重試都要保留其 WAL 與共用配額。
        schedule = self.root / '_state/schedule.sqlite'
        publish(self.root / '_state/schedule-owner.json', dict(archive_id='merged'))
        config = fixture.old.config()
        with closing(fixture.old.Schedule(schedule, config)) as worker:
            worker.pause_ws(60)
            self.assertTrue(gc.has_sidecar(schedule))
            receipt = gc.reclaim(self.root)
            self.assertEqual(receipt['status'], 'complete')
            self.assertNotIn('_state/schedule.sqlite', receipt['files'])
            self.assertFalse(self.db.exists())
            self.assertEqual(gc.reclaim(self.root), receipt)
            # 回收後由原連線更新，再從另一席的新連線查證冷卻時間。
            worker.pause_ws(120)
            with gc.connect(schedule) as db:
                until, = db.execute("SELECT until FROM cooldown WHERE scope='ws-handshake'").fetchone()
                self.assertGreater(until, worker.now() + 60)

    def test_corrupt_archive_foreign_watermark_and_live_writer_keep_database(self):
        # 原檔損壞、標記混入另一批與現役寫入者任一條件都須保留工作庫。
        with gc.exclusive(self.root/'.collector.lock',shared=True):
            with self.assertRaises(BlockingIOError):
                gc.reclaim(self.root)
        mark = self.root/'workers/B/sealed.json'
        value = read(mark)
        publish(mark,dict(value,run_id='other'))
        with self.assertRaisesRegex(ValueError,'watermark'):
            gc.reclaim(self.root)
        publish(mark,value)
        day = next((self.root/'archive').glob('*.jsonl.gz'))
        day.write_bytes(day.read_bytes()[:-1])
        with self.assertRaises((OSError,ValueError,EOFError)):
            gc.reclaim(self.root)
        self.assertTrue(self.db.exists())
        self.assertFalse((self.root/'_state/reclaim.json').exists())

    def test_two_reclaimed_runs_pair_only_the_common_trade(self):
        # 兩份完整歸檔各有兩筆、交集一筆，工作庫都已移除時交接重播仍有三筆。
        new = self.root.parent/'next'
        finalized(new,first=2)
        for batch in (self.root,new):
            gc.reclaim(batch)
        report = fixture.norm.replay(fixture.norm.mapper_for('binance'),new,self.root.parent/'csv',previous_input=self.root)
        self.assertEqual(report['run_merge']['matched_rows'],1)
        self.assertEqual(sum(report['rows'].values()),3)
        self.assertEqual(report['recovery_warnings'],[])

    def test_open_run_and_unacknowledged_spool_refused(self):
        # 停止狀態與 spool 內容要分別驗證；報告或游標落後均保留原檔。
        path = self.root/'manifest.json'
        manifest = read(path)
        publish(path,dict(manifest,status='running'))
        with self.assertRaisesRegex(ValueError,'finalized'):
            gc.reclaim(self.root)
        publish(path,manifest)
        with closing(sqlite3.connect(self.root/'_spool/A/spool.sqlite')) as db,db:
            db.execute('UPDATE state SET ack=0')
        with self.assertRaisesRegex(ValueError,'acknowledged'):
            gc.reclaim(self.root)
        self.assertTrue(self.db.exists())

    def test_interrupted_unlink_resumes_from_verified_receipt(self):
        # 第一個工作庫已移除時中斷，重啟依可攜歸檔和事件報告完成其餘回收。
        unlink = Path.unlink
        def interrupt(path, *args, **kwargs):
            # 模擬已提交刪除許可後的程序中斷。
            if path==self.root/'_state/index_archive.sqlite':
                raise OSError('interrupted')
            return unlink(path,*args,**kwargs)
        with patch.object(Path,'unlink',interrupt), self.assertRaisesRegex(OSError,'interrupted'):
            gc.reclaim(self.root)
        self.assertFalse(self.db.exists())
        self.assertEqual(read(self.root/'_state/reclaim.json')['status'],'verified')
        self.assertEqual(gc.reclaim(self.root)['status'],'complete')


def role(family,slot):
    # 建立固定的舊映像及角色供交接測試追蹤操作對象。
    return dict(id=f'{family}-{slot}',project='old',image='sha256:old',user='0:0')


class RotationTests(unittest.TestCase):
    def setUp(self):
        # 以單一交易所驗證狀態機，Compose 掛載與選中哪些角色另以實際參數檢查。
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.parent = Path(tmp.name).resolve()
        self.old = self.parent/'old'
        self.root = self.old/'binance'
        self.root.mkdir(parents=True)
        self.record = dict(old_id='run-one',phase='overlap',roles={s:role('binance',s) for s in ('A','B','merge')})
        self.job = dict(old=str(self.old),new=str(self.parent/'new'),project='new',image='sha256:new',
                        families={'binance':self.record},launched=True)
        publish(self.root/'manifest.json',dict(run_id='run-one',status='running'))

    def test_resumable_handover_verifies_before_retiring_and_publishing(self):
        # 模擬首輪未就緒、兩席正常停止、緩衝及收尾失敗重試，直到所有收據完成才換 active。
        journal = self.parent/'.rotation.json'
        publish(journal,self.job)
        pointer = self.parent/'.active-run.json'
        publish(pointer,dict(path=str(self.old)))
        def stop(roles):
            # 已核對的兩席收到正常停止後會寫下最後水位。
            for r in roles:
                slot = r['id'].split('-')[1]
                if slot in ('A','B'):
                    p = self.root/'workers'/slot/'sealed.json'
                    p.parent.mkdir(parents=True,exist_ok=True)
                    publish(p,dict(run_id='run-one',worker=slot,stopped=True))
        def offline(root, image, user, *cmd):
            # 分別核對舊映像結案與新映像回收的命令及其目錄擁有者。
            self.assertEqual((root,user),(self.root,'0:0'))
            if cmd[0]=='merge-once':
                self.assertEqual(image,'sha256:old')
                raise ValueError('temporary archive failure')
            self.assertEqual((image,cmd),('sha256:new',('reclaim',)))
            publish(root/'_state/reclaim.json',dict(run_id='run-one',status='complete',removed_bytes=1234))
        with (patch.object(rotation,'launch'),patch.object(engine,'containers',return_value=[]),
              patch.object(rotation,'readiness',side_effect=[['waiting'],[]]),
              patch.object(engine,'stop',side_effect=stop) as stopped,patch.object(engine,'offline',side_effect=offline),
              patch.object(engine,'remove_stopped') as remove,patch.object(engine,'remove_network')):
            run = lambda: rotation.tick(self.parent,None,24)
            self.assertEqual(run()['exchanges']['binance']['phase'],'overlap')
            stopped.assert_not_called()
            self.assertEqual(run()['exchanges']['binance']['phase'],'buffer')
            self.assertIn('300',run()['exchanges']['binance']['waiting'][0])
            job = read(journal)
            job['families']['binance']['after'] = time.time()-1
            publish(journal,job)
            self.assertIn('temporary',run()['errors']['binance'])
            self.assertEqual(read(pointer)['path'],str(self.old))
            remove.assert_not_called()
            (self.root/'_state').mkdir()
            publish(self.root/'manifest.json',dict(run_id='run-one',status='stopped',raw_records=9))
            publish(self.root/'_state/archive-health.json',dict(ok=True,verified_through_seq=9))
            self.assertEqual(run()['status'],'complete')
            self.assertEqual(read(pointer)['path'],'new')
            self.assertFalse(journal.exists())
            remove.assert_called_once()

    def test_mount_role_and_project_are_required(self):
        # 掛載正確但入口席位錯誤或來自其他專案的容器，不能成為停止目標。
        item = dict(Id='full-id',Image='image',Args=[engine.ENTRY,'capture','--exchange','binance','--slot','A','--output','/data'],
                    Config=dict(User='',Labels={'com.docker.compose.project':'old','com.docker.compose.service':'binance-a'}),
                    State=dict(Running=True,Health=dict(Status='healthy')),Mounts=[dict(Type='bind',Destination='/data',Source=str(self.root))])
        self.assertEqual(engine.seats(self.old,'binance',[item],'old')['A']['id'],'full-id')
        self.assertFalse(engine.seats(self.parent/'else','binance',[item]))
        with self.assertRaises(ValueError):
            engine.seats(self.old,'binance',[item],'new')
        item['Args'][5] = 'B'
        with self.assertRaises(ValueError):
            engine.seats(self.old,'binance',[item])

    def replacement(self):
        # 真實來源配置、兩代 WS 心跳、REST 租約與歸檔目錄，僅替代 Docker daemon。
        root = Path(self.job['new'])/'binance'
        cfg = rotation.group_config('binance',settings=dict(tokens=['BTC'],markets={'binance-futures':['trade','openInterest']}))
        fixture.capture.initialize_run(root,cfg)
        manifest = read(root/'manifest.json')
        self.record['expected'] = manifest['identity']
        now = time.time()
        plan = dict(checked=now-2,samples={})
        for slot in ('A','B'):
            folder = root/'workers'/slot
            folder.mkdir(parents=True)
            publish(folder/'sealed.json',dict(worker=slot,run_id=manifest['run_id'],last=1,stopped=False,boundary=now))
            name = 'binance-futures/BTCUSDT/trade'
            feed = dict(session='ws'+slot,connected=True,subscribed=True,last_delivery=2,last_data_us=int((now-2)*1e6))
            state = dict(worker=slot,identity=manifest['identity'],started=now-500,updated=now-2,written=2,feeds={name:feed})
            plan['samples'][slot] = rotation.snapshot(state,{},now-2,cfg['redundancy'])
            state['written'] = feed['last_delivery'] = 4
            publish(folder/'health.json',state)
        publish(root/'_state/ws-health.json',plan)
        with closing(fixture.archive.catalog(root,manifest['run_id'])) as db, db:
            db.execute("INSERT INTO sources VALUES('ready.jsonl',1,2,'checksum',1)")
        publish(root/'_state/archive-health.json',dict(ok=True,updated=now,verified_through_seq=2))
        schedule = fixture.old.Schedule(root/'_state/schedule.sqlite',cfg)
        with schedule.db:
            schedule.db.execute('INSERT INTO progress SELECT id,? FROM jobs',(now,))
        schedule.close()
        return root

    def test_receiving_archiving_and_rest_evidence_gate_old_stop(self):
        # 容器健康本身不足；錯誤席位、靜默來源、首輪 REST 及同批歸檔序號都分別核對。
        root = self.replacement()
        roles = {s:dict(health='healthy',running=True,image=self.job['image']) for s in ('A','B','merge')}
        with patch.object(engine,'containers',return_value=[]),patch.object(engine,'seats',return_value=roles):
            check = lambda: rotation.readiness(root.parent,'binance',self.job,self.record)
            self.assertEqual(check(),[])
            p = root/'workers/A/health.json'
            state = read(p)
            changed = read(p)
            changed['feeds']['binance-futures/BTCUSDT/trade']['subscribed'] = False
            publish(p,changed)
            self.assertIn('WS',check()[0])
            publish(p,state)
            p = root/'_state/archive-health.json'
            report = read(p)
            publish(p,dict(report,verified_through_seq=3))
            self.assertIn('catalog',check()[0])
            publish(p,report)
            with closing(sqlite3.connect(root/'_state/schedule.sqlite')) as db,db:
                db.execute("DELETE FROM progress WHERE id LIKE '%openInterest'")
            self.assertTrue(any('openInterest' in message for message in check()))
            self.record['old_id'] = read(root/'manifest.json')['run_id']
            with self.assertRaisesRegex(ValueError,'identity'):
                check()

    def test_not_due_and_subset_settings_do_not_touch_docker(self):
        # 未到期只看 manifest；明確要求交接時也不能悄悄刪減舊批正在收集的來源。
        m = dict(status='running',capture_mode='sealed_workers',archive_layout_version=1,run_id='one',
                 started_us=time.time_ns()//1000,config=dict(family='binance',market_settings={
                     'binance-futures':dict(symbols=['BTCUSDT'],channels=['trade','bookTicker'])}))
        publish(self.root/'manifest.json',m)
        with patch.object(rotation,'FAMILIES',{'binance':True}),patch.object(engine,'register') as docker:
            self.assertEqual(rotation.begin(self.old,self.parent,False,24)['status'],'collecting')
            with patch.object(rotation,'load_settings',return_value=dict(tokens=['BTC'],markets={'binance-futures':['trade']})):
                with self.assertRaisesRegex(ValueError,'bookTicker'):
                    rotation.begin(self.old,self.parent,True,24)
            docker.assert_not_called()
        self.assertFalse((self.parent/'.rotation.json').exists())

    def bootstrap_roles(self):
        # 舊批無 release.json，重建失敗重跑同一候選，記下兩代映像與前一批路徑。
        old_roles = {}
        settings = rotation.load_settings()
        for family in rotation.FAMILIES:
            root = self.old/family
            root.mkdir(exist_ok=True)
            cfg = rotation.group_config(family,settings=settings)
            publish(root/'manifest.json',dict(run_id=family,started_us=1,status='running',capture_mode='sealed_workers',
                    archive_layout_version=1,config=cfg,identity=dict(code_hash='historical')))
            (root/'_state').mkdir(exist_ok=True)
            fixture.old.Schedule(root/'_state/schedule.sqlite',cfg).close()
            fixture.archive.catalog(root,family).close()
            old_roles[family] = {s:role(family,s) for s in ('A','B','merge')}
        return old_roles

    def test_empty_bootstrap_retry_preserves_old_collectors_and_rejects_data(self):
        # 首次交接可讀舊版絕對路徑；有任何暫存或新歸檔時，連候選容器也不停止。
        old_roles = self.bootstrap_roles()
        journal = self.parent/'.rotation.json'
        for roles in old_roles.values():
            for v in roles.values():
                v['running'] = True
        with (patch.object(engine,'register',return_value=old_roles) as register,
              patch.object(rotation,'compose_up',return_value=0),patch.object(engine,'docker',return_value='candidate'),
              patch.object(engine,'stop') as stop,patch.object(engine,'remove_stopped') as remove,
              patch.object(engine,'remove_network')):
            job = rotation.begin(self.old,self.parent,True,24)
            rotation.launch(job,journal)
            publish(journal,dict(job,code='broken'))
            new = Path(job['new'])
            release = rotation.read_deployment(new/'release.json')
            publish(new/'release.json',release)
            candidates = {ex:{s:dict(id=ex+s,image='candidate',user=f'{os.getuid()}:{os.getgid()}',
                          project=release['merger_project'] if s=='merge' else job['project'])
                          for s in roles} for ex,roles in old_roles.items()}
            register.side_effect = lambda root,_:old_roles if root==self.old else candidates
            spool = new/'bybit/_spool'
            spool.mkdir()
            with self.assertRaisesRegex(ValueError,'already has data'):
                rotation.retry_empty(self.parent,self.old,24)
            stop.assert_not_called()
            spool.rmdir()
            result = rotation.retry_empty(self.parent,self.old,24)
            self.assertEqual(result['status'],'overlap')
            self.assertEqual(set(v['id'] for v in stop.call_args.args[0]),{e+s for e in candidates for s in candidates[e]})
            self.assertEqual([c.args[0] for c in remove.call_args_list],list(candidates.values()))
            self.assertTrue((Path(result['backup'])/new.name/'release.json').exists())
            self.assertTrue((self.old/'binance/manifest.json').exists())
            self.assertEqual(read(journal)['old'],self.old.name)
            self.assertEqual(read(journal)['new'],Path(result['new']).name)
            self.assertEqual(read(Path(result['new'])/'release.json')['merged'],'../merged')

    def test_legacy_bootstrap_reuses_candidate_after_failed_compose(self):
        # Compose 建置失敗可從磁碟上的相對路徑重新找到同一候選。
        old_roles = self.bootstrap_roles()
        journal = self.parent/'.rotation.json'
        with patch.object(engine,'register',return_value=old_roles):
            job = rotation.begin(self.old,self.parent,True,24)
        self.assertIsNone(job['image'])
        with patch.object(rotation,'compose_up',side_effect=[1,0]) as compose,patch.object(engine,'docker',return_value='sha256:new'):
            with self.assertRaisesRegex(RuntimeError,'launch'):
                rotation.launch(job,journal)
            again = rotation.read_deployment(journal)
            rotation.launch(again,journal)
            self.assertEqual(compose.call_args_list[0],compose.call_args_list[1])
        self.assertEqual(read(Path(job['new'])/'release.json')['previous'],'../'+self.old.name)
        self.assertEqual((read(journal)['image'],read(journal)['new']),('sha256:new',Path(job['new']).name))
        self.assertFalse((self.parent/'.active-run.json').exists())
