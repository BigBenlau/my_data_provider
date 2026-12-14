"""交接中升級使用真實相對目錄、封段、歸檔與重播鎖，Docker 使用可中斷的替身。"""
import asyncio
from contextlib import closing
from importlib import import_module
import json
import os
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from test_continuous_archive import MID, cohorts, container, engine, merge, old, publish, read, rotation, seal, trade
from test_collector_optimization import health, status, upgrade, worker

norm = import_module('02_normalize_tardis.normalization')


class UpgradeTests(unittest.TestCase):
    def setUp(self):
        # 所有路徑都在臨時資料夾，模擬兩個存在的批次及新候選。
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name).resolve()/'raw'
        self.base.mkdir()
        self.target,self.middle,self.old = [self.base/a for a in ('next','current','legacy')]
        for base in (self.target,self.middle,self.old):
            base.mkdir()
        self.fixed = self.base/'merged/binance'
        self.quota = self.old/'binance/_state/schedule.sqlite'
        self.quota.parent.mkdir(parents=True)
        self.cfg = old.config()
        with closing(old.Schedule(self.quota,self.cfg)):
            pass

    def fresh(self):
        # 建立舊固定入口和互不依賴的新歸檔，保留同一出口排程。
        cohorts.attach(self.middle/'binance',self.fixed,self.cfg)
        self.archive = upgrade.fresh_layout(self.base,self.target,self.cfg,self.quota)
        self.record = dict(archive_id=read(self.archive/'manifest.json')['run_id'],
                           previous_archive=read(self.fixed/'manifest.json')['run_id'],
                           old_id=read(self.middle/'binance/manifest.json')['run_id'])
        self.assertNotEqual(self.record['archive_id'],self.record['previous_archive'])
        self.assertEqual(cohorts.schedule_path(self.target/'binance'),self.quota)
        self.assertNotIn('predecessor',read(self.archive/'manifest.json'))

    def test_atomic_switch_after_replay_then_resume_after_interruption(self):
        # 02 讀舊檔時拒絕交換。交換後還沒修正舊入口就中斷，重跑也不能把兩份檔案交換回去。
        self.fresh()
        before = self.middle/'binance/workers/A/original.ready'
        before.parent.mkdir(parents=True)
        before.write_bytes(b'keep')
        switch = lambda: upgrade.switch_archive(self.base,self.middle,self.target,self.record)
        original = read(self.fixed/'manifest.json')
        with norm.pinned_archive(self.fixed,original):
            with self.assertRaises(BlockingIOError):
                switch()
        self.assertFalse(self.fixed.is_symlink())
        with patch.object(upgrade.os,'replace',side_effect=OSError('interrupted')):
            with self.assertRaisesRegex(OSError,'interrupted'):
                switch()
        self.assertEqual(self.fixed.resolve(),self.archive)
        switch()
        switch()
        self.assertEqual(before.read_bytes(),b'keep')
        self.assertEqual(cohorts.archive_root(self.middle/'binance'),self.base/'preserved-next/binance')
        self.assertFalse(os.path.isabs(os.readlink(self.fixed)))
        self.assertFalse(os.path.isabs(os.readlink(self.middle/'binance')))
        with self.assertRaisesRegex(ValueError,'identity changed'),norm.pinned_archive(self.fixed,original):
            self.fail('不得把新 run 當成舊 run')

    def test_verified_snapshot_requires_matching_request_and_depth(self):
        # 舊成功紀錄、無接合的快照或未達驗證序號的成交都不能提前放行。
        self.cfg['market_settings'] = {'binance-futures':dict(symbols=['BTCUSDT'],
                                        channels=['depth@0ms','depthSnapshot','openInterest'])}
        self.fresh()
        root = self.target/'binance'
        request = dict(exchange='binance-futures',symbol='BTCUSDT',session='rest',kind='rest',time_unit='ms')
        snapshot = dict(request,channel='depthSnapshot',raw=json.dumps(dict(lastUpdateId=100,bids=[['99','1']],
                        asks=[['101','1']])),request_id='new',archive_warmup=True,local_timestamp=MID+1)
        interest = dict(request,channel='openInterest',request_id='oi',local_timestamp=MID+2,
                        raw=json.dumps(dict(symbol='BTCUSDT',openInterest='30',time=1234)))
        seal(root,'A',[snapshot,interest])
        seal(root,'B',[old.event('depth@0ms',101,local=MID+3)])
        report = merge.merge_once(self.archive)
        self.assertEqual(report['verified_through_seq'],3)
        self.assertEqual(read(self.archive/'manifest.json')['started_us'],MID+1)
        name = 'binance-futures/BTCUSDT/depthSnapshot'
        missing = lambda seq: upgrade.verified_rest(root,self.archive,seq)
        with upgrade.connect(self.quota,'rw') as db,db:
            db.execute("UPDATE startup SET request_id='old',success=1")
        self.assertEqual(missing(3),[name])
        with upgrade.connect(self.quota,'rw') as db,db:
            db.execute("UPDATE startup SET request_id='new',success=1")
        self.assertEqual(missing(2),[name])
        self.assertEqual(missing(3),[])
        with upgrade.connect(self.archive/'_state/merge.sqlite','rw') as db,db:
            db.execute("UPDATE snapshot_links SET matched_seq=NULL")
        self.assertEqual(missing(3),[name])
        with upgrade.connect(self.quota) as db:
            self.assertIsNone(db.execute("SELECT success FROM startup WHERE id=?",(name,)).fetchone()[0])

    def test_status_is_observational_on_live_files(self):
        # 唯讀觀察不產生任何 SQLite、鎖、journal 或新檔，亦不變更檔案內容和時間。
        self.fresh()
        root = self.target/'binance'
        seal(root,'A',[trade(1)])
        seal(root,'B',[trade(1)])
        merge.merge_once(self.archive)
        upgrade.publish_deployment(self.base/'.rotation.json',dict(target=str(self.target),new=str(self.middle)))
        baseline = lambda: {p:(p.stat().st_mtime_ns,p.read_bytes()) for p in self.base.rglob('*') if p.is_file()}
        before = baseline()
        row = status.report(self.base,'binance',time.time(),None)
        self.assertEqual(row['archive_id'],self.record['archive_id'])
        self.assertEqual(len(row['coverage']),9)
        self.assertTrue(all(v['status']=='uncovered' for v in row['coverage'].values()))
        self.assertEqual(before,baseline())

    def registered(self, job, family, inventory):
        # 以 Docker inspect 結構模擬主機端入口、舊版服務和實際綁定的配額目錄。
        first = self.old/family
        middle = self.middle/family
        fixed = self.base/'merged'/family
        cfg = old.group_config(family)
        oldid = 'legacy-'+family
        (first/'_state').mkdir(parents=True,exist_ok=True)
        quota = first/'_state/schedule.sqlite'
        with closing(old.Schedule(quota,cfg)):
            pass
        publish(first/'manifest.json',dict(run_id=oldid,config=cfg))
        cohorts.attach(middle,fixed,cfg)
        manifest = read(fixed/'manifest.json')
        publish(fixed/'manifest.json',dict(manifest,predecessor=dict(run_id=oldid,path=first.relative_to(self.base).as_posix())))
        publish(fixed/'_state/quota.json',dict(path=str(quota.parent.relative_to(self.base))))
        for name,folder,owner,archive in [('first',first,'first',first),('mid',middle,'merge',fixed)]:
            items = [container(name,family+'-'+s.lower(),folder,'capture','--exchange',family,'--slot',s,'--output','/data')
                     for s in ('A','B')]
            items.append(container(owner,family,archive,'merge-once','--input','/data','--follow'))
            for item in items:
                item['Mounts'].append(dict(Destination='/quota',Type='bind',RW=True,Source=str(quota.parent)))
                if name=='mid':
                    item['Config']['User'] = f'{os.getuid()}:{os.getgid()}'
            inventory.extend(items)
        roles = engine.seats(self.old,family,inventory,'first')
        job['families'][family] = dict(phase='overlap',old_id=oldid,roles=roles,
                                      expected=read(middle/'manifest.json')['identity'])

    def inventory(self):
        # 原交接紀錄使用可搬動的相對路徑，每家保有兩代不同的部署身分。
        job = dict(old=str(self.old),new=str(self.middle),image='image',project='mid',launched=True,families={})
        inventory = []
        for ex in upgrade.FAMILIES:
            self.registered(job,ex,inventory)
        upgrade.publish_deployment(self.middle/'release.json',dict(project='mid',image='image',
                                   merger_project='merge',merged=str(self.base/'merged')))
        upgrade.publish_deployment(self.base/'.rotation.json',job)
        return inventory

    def test_preview_no_writes_and_reject_wrong_quota(self):
        # 已有三十個容器的交接只預覽，任何錯誤的掛載都阻止建置。
        inventory = self.inventory()
        snapshot = lambda: {p:p.lstat().st_mtime_ns for p in self.base.rglob('*')}
        before = snapshot()
        with patch.object(engine,'containers',return_value=inventory),patch.object(upgrade,'build_image') as build:
            result = upgrade.prepare(self.base,True)
            self.assertEqual((result['status'],len(result['exchanges'])),('preview',5))
            self.assertEqual(before,snapshot())
            inventory[-1]['Mounts'][-1]['Source'] = str(self.base)
            with self.assertRaisesRegex(ValueError,'quota mount'):
                upgrade.prepare(self.base,True)
            build.assert_not_called()

    def launch(self, root, project, families, image, **kwargs):
        # 模擬 Compose 成功但主機未收到結果，重試只能接續原部署。
        self.assertEqual(families,['binance'])
        if any(c['Image']==image for c in self.items):
            return 0
        batch = root/'binance'
        dest = cohorts.archive_root(batch)
        owner = upgrade.read_deployment(root/'release.json')['merger_projects']['binance']
        items = [container(project,'binance-'+s.lower(),batch,'capture','--exchange','binance',
                           '--output','/data','--slot',s) for s in ('A','B')]
        items.append(container(owner,'binance',dest,'merge-once','--follow','--input','/data'))
        for item in items:
            item['Image'] = image
            item['Config']['User'] = f'{os.getuid()}:{os.getgid()}'
            item['Mounts'].append(dict(Destination='/quota',Type='bind',RW=True,Source=str(self.quota.parent)))
        self.items.extend(items)
        publish(dest/'_state/archive-health.json',dict(verified_through_seq=3,verified_inputs={'A':3,'B':2}))
        raise RuntimeError('lost compose reply')

    def stop(self, roles):
        # 某席退出後封尾，舊原文和未驗證的封段繼續保留。
        for role in roles:
            self.assertEqual(role['image'],'image')
            item = next(v for v in self.items if v['Id']==role['id'])
            item['State']['Running'] = False
            if 'capture' not in item['Args']:
                continue
            slot = item['Args'][item['Args'].index('--slot')+1]
            folder = Path(item['Mounts'][0]['Source'])
            path = folder/'workers'/slot
            path.mkdir(parents=True,exist_ok=True)
            publish(path/'sealed.json',dict(stopped=True,worker=slot,run_id=read(folder/'manifest.json')['run_id']))
            (path/'input.ready').write_bytes(b'original')

    def test_resume_first_launch_and_stop_only_with_verified_rest(self):
        # 啟動回覆丟失後，cron 續跑同一批次和映像。缺 REST 時兩代均保留，通過後僅停該家的六個舊角色。
        self.items = self.inventory()
        journal = self.base/'.rotation.json'
        with (patch.object(engine,'containers',return_value=self.items),
              patch.object(upgrade,'build_image',return_value='new-image') as build,
              patch.object(upgrade,'compose_up',side_effect=self.launch),
              patch.object(engine,'stop',side_effect=self.stop) as stop,
              patch.object(engine,'remove_stopped') as removed,
              patch.object(upgrade,'readiness',return_value=[]),
              patch.object(upgrade,'verified_rest',side_effect=[['snapshot'],[],[],[]])):
            result = upgrade.prepare(self.base,False)
            self.assertIn('lost compose reply',result['errors']['binance'])
            self.assertEqual(result['exchanges']['binance']['phase'],'launching')
            original = read(journal)['target']
            self.assertFalse(Path(original).is_absolute())
            tick = lambda: rotation.tick(self.base,None,24)
            self.assertEqual(tick()['exchanges']['binance']['phase'],'overlap')
            self.assertIn('snapshot',tick()['exchanges']['binance']['waiting'][0])
            stop.assert_not_called()
            self.assertEqual(tick()['exchanges']['binance']['phase'],'complete')
            self.assertEqual(build.call_count,1)
            self.assertEqual(read(journal)['target'],original)
            self.assertEqual(sum(len(c.args[0]) for c in stop.call_args_list),6)
            self.assertEqual(removed.call_count,2)
            self.assertEqual((self.middle/'binance/workers/A/input.ready').read_bytes(),b'original')
            self.assertEqual(self.fixed.resolve(),cohorts.archive_root(self.base/original/'binance'))
            self.assertEqual(read(journal)['upgrade']['families']['binance']['receipt']['seq'],3)
            self.assertTrue(all(r['phase']=='queued' for k,r in read(journal)['upgrade']['families'].items() if k!='binance'))

    def test_switching_resumes_on_compatible_host_and_keeps_image_for_next_market(self):
        # 原版本停完舊寫入者後才更新主機。既有映像、正式歸檔和下一家的預期身分都必須延續。
        self.items = self.inventory()
        runtime = import_module('01_collector.runtime.redundancy')
        tick = lambda: rotation.tick(self.base,None,24)
        with (patch.object(engine,'containers',return_value=self.items),
              patch.object(upgrade,'build_image',return_value='new-image') as build,
              patch.object(upgrade,'compose_up',side_effect=self.launch),
              patch.object(engine,'stop',side_effect=self.stop) as stop,
              patch.object(engine,'remove_stopped') as removed,
              patch.object(upgrade,'readiness',return_value=[]),
              patch.object(upgrade,'verified_rest',side_effect=[[],[],['snapshot'],['snapshot'],[]])):
            release = upgrade.prepare(self.base,False)
            self.assertEqual(tick()['exchanges']['binance']['phase'],'overlap')
            self.assertEqual(tick()['exchanges']['binance']['phase'],'switching')
            stop.reset_mock()
            files = {'01_collector/runtime/worker.py':'verified'}
            updated = {**files,'01_collector/deploy/rotate.py':'new'}
            with (patch.object(upgrade,'PINNED_CAPTURE',release['code']),
                  patch.object(upgrade,'COMPATIBLE_RUNTIME',upgrade.fingerprint(files)),
                  patch.object(upgrade,'code_hashes',return_value=updated),
                  patch.object(runtime,'code_hashes',return_value=updated)):
                self.assertIn('snapshot',tick()['exchanges']['binance']['waiting'][0])
                removed.assert_not_called()
                result = tick()
                self.assertEqual(result['exchanges']['binance']['phase'],'complete')
                self.assertEqual((result['target'],result['image']),(release['target'],release['image']))
                job = upgrade.read_deployment(self.base/'.rotation.json')
                record = job['upgrade']['families']['bybit']
                with patch.object(upgrade,'advance',return_value=['waiting']):
                    self.assertEqual(upgrade.stage(self.base,job,'bybit',record),[])
                manifest = read(Path(job['target'])/'bybit/manifest.json')
                self.assertEqual(manifest['identity'],record['expected'])
                self.assertNotEqual(runtime.code_version(),record['expected']['code_hash'])
            stop.assert_not_called()
            self.assertEqual((build.call_count,removed.call_count),(1,2))

    def test_pinned_release_rejects_unrelated_images_and_runtime_changes(self):
        # 只有已核對的上一版可以續跑。不能以任何第三方映像或其他批次的身分跳過檢查。
        code = upgrade.PINNED_CAPTURE
        up = dict(image='original',code=code,families={ex:dict(expected=dict(code_hash=code)) for ex in upgrade.FAMILIES})
        publish(self.target/'release.json',dict(image='original',code=code))
        files = {'01_collector/deploy/compose.yaml':'original'}
        with (patch.object(upgrade,'code_hashes',return_value=files),
              patch.object(upgrade,'COMPATIBLE_RUNTIME',upgrade.fingerprint(files))):
            upgrade.verify_release(self.target,up)
            for wrong in (dict(up,image='other'),dict(up,code='other'),dict(up,families={})):
                with self.assertRaisesRegex(ValueError,'checkout'):
                    upgrade.verify_release(self.target,wrong)
            files['01_collector/deploy/compose.yaml'] = 'changed'
            with self.assertRaisesRegex(ValueError,'checkout'):
                upgrade.verify_release(self.target,up)

    def sealed_previous(self, job, ex, age=900):
        # 還原第一代停收封尾後的現場。兩席有不同的最終序號，原合併器仍運行。
        root = self.old/ex
        prior = job['families'][ex]
        prior.update(phase='buffer',after=time.time()-age+300)
        publish(root/'manifest.json',dict(read(root/'manifest.json'),status='running'))
        self.stop([prior['roles'][s] for s in 'AB'])
        for s,last in zip('AB',(243321635,243361530)):
            path = root/'workers'/s/'sealed.json'
            stamp = time.time()-age
            publish(path,dict(read(path),boundary=stamp,last=last))
            os.utime(path,(stamp,stamp))

    def stalled_upgrade(self):
        # 建立真實交接檔、掛載及容器身分，第三代 A/B 正常，只有正式合併器因 legacy 等待而不健康。
        self.items = self.inventory()
        self.journal = self.base/'.rotation.json'
        job = upgrade.read_deployment(self.journal)
        with patch.object(engine,'containers',return_value=self.items):
            up = job['upgrade'] = upgrade.preflight(self.base,job)
        job['target'] = str(self.target)
        _,project = upgrade.batch_directory(self.base/'.active-run.json',self.target,up['settings'])
        up.update(project=project,image='new-image')
        up['families']['binance']['phase'] = 'complete'
        upgrade.provision(self.base,job,up)
        self.sealed_previous(job,'bybit')
        rec = up['families']['bybit']
        archive = self.base/'merged/bybit'
        cohorts.attach(self.target/'bybit',archive,old.group_config('bybit'))
        writer = next(c for c in self.items if c['Id']==rec['roles']['merge']['id'])
        writer.update(Id='replacement-writer',Image=up['image'])
        writer['State']['Health']['Status'] = 'unhealthy'
        for slot in 'AB':
            item = container(project,'bybit-'+slot.lower(),self.target/'bybit','capture','--exchange','bybit',
                             '--output','/data','--slot',slot)
            item['Image'] = up['image']
            item['Mounts'].append(dict(Destination='/quota',Type='bind',RW=True,Source=str(self.old/'bybit/_state')))
            self.items.append(item)
        rec.update(phase='overlap',archive_id=rec['previous_archive'],
                   target_roles=engine.running_roles(self.target,'bybit',self.items,project))
        publish(archive/'_state/archive-health.json',dict(ok=True,verified_through_seq=317000000))
        upgrade.publish_deployment(self.journal,job)
        return job

    def legacy_offline(self, root, image, user, *cmd):
        # 驗證結案使用第一代映像，回收另用新映像。實際檔案是下一輪 cron 的唯一依據。
        self.assertEqual(root.parent,self.old)
        m = read(root/'manifest.json')
        if cmd[0]=='merge-once':
            self.assertEqual((image,cmd),('image',('merge-once','--buffer-seconds','300','--finalize')))
            publish(root/'manifest.json',dict(m,status='stopped',raw_records=316829659))
            publish(root/'_state/archive-health.json',dict(ok=True,verified_through_seq=316829659))
        else:
            self.assertEqual((image,cmd),('new-image',('reclaim',)))
            publish(root/'_state/reclaim.json',dict(run_id=m['run_id'],status='complete',removed_bytes=123))

    def test_buffer_closes_before_merger_health_but_reclaim_and_retirement_still_wait(self):
        # Bybit 原事故。新版不健康時必須釋放排序水位，不能提前刪原庫或停止第二代。
        job = self.stalled_upgrade()
        prior = job['families']['bybit']
        tick = lambda: rotation.tick(self.base,None,24)['exchanges']['bybit']
        with (patch.object(engine,'containers',return_value=self.items),
              patch.object(engine,'stop',side_effect=self.stop) as stopped,
              patch.object(engine,'offline',side_effect=self.legacy_offline) as offline,
              patch.object(engine,'remove_stopped') as removed):
            result = tick()
            self.assertIn('merge: replacement container unhealthy',result['waiting'][0])
            self.assertEqual((result['phase'],result['legacy_phase'],result['legacy_finalized_seq']),
                             ('overlap','finalized',316829659))
            self.assertEqual(tick(),result)
            stopped.assert_called_once_with([prior['roles']['merge']])
            self.assertEqual(offline.call_count,1)
            removed.assert_not_called()
            proof = self.base/'merged/bybit/_state/predecessor-complete.json'
            with (patch.object(upgrade,'readiness',return_value=[]),
                  patch.object(rotation,'readiness',return_value=['second pair stays'])):
                for rid,seq in (('wrong',316829659),(prior['old_id'],316829658)):
                    publish(proof,dict(run_id=rid,last=seq))
                    self.assertIn('predecessor',tick()['waiting'][0])
                self.assertEqual(offline.call_count,1)
                removed.assert_not_called()
                publish(proof,dict(run_id=prior['old_id'],last=316829659))
                result = tick()
                self.assertEqual(result['legacy_phase'],'complete')
                self.assertEqual(result['waiting'],['second pair stays'])
                self.assertEqual(offline.call_count,2)
                removed.assert_called_once_with(prior['roles'])
                self.assertEqual(stopped.call_count,1)

    def test_interrupted_stop_keeps_buffer_and_recovers_manual_finalization(self):
        # 停收後尚未更新 journal 即中斷，採最後一次封尾時間。人工已結案也不重跑離線命令。
        job = self.stalled_upgrade()
        prior = job['families']['bybit']
        prior.update(phase='overlap')
        del prior['after']
        path = self.old/'bybit/workers/B/sealed.json'
        os.utime(path,None)
        upgrade.publish_deployment(self.journal,job)
        tick = lambda: rotation.tick(self.base,None,24)['exchanges']['bybit']
        with (patch.object(engine,'containers',return_value=self.items),patch.object(engine,'stop') as stop,
              patch.object(engine,'offline') as offline,patch.object(engine,'remove_stopped') as removed):
            self.assertEqual(tick()['legacy_phase'],'buffer')
            stop.assert_not_called()
            self.legacy_offline(self.old/'bybit','image','','merge-once','--buffer-seconds','300','--finalize')
            self.stop([prior['roles']['merge']])
            with patch.object(upgrade.time,'time',return_value=time.time()+305):
                self.assertEqual(tick()['legacy_phase'],'finalized')
            offline.assert_not_called()
            removed.assert_not_called()

    def test_unverified_finalize_retries_and_does_not_prevent_another_sealed_batch_closing(self):
        # 指令退出但末端不符時原庫保留。另一家已停收的舊批可結案，不能啟動第二家新席位。
        job = self.stalled_upgrade()
        self.sealed_previous(job,'okx')
        upgrade.publish_deployment(self.journal,job)
        def partial(root,*args):
            # 模擬舊程式只寫完 manifest，歸檔健康檔尚未完成。
            self.legacy_offline(root,*args)
            if root.name=='bybit':
                publish(root/'_state/archive-health.json',dict(ok=True,verified_through_seq=1))
        with (patch.object(engine,'containers',return_value=self.items),patch.object(engine,'stop',side_effect=self.stop),
              patch.object(engine,'offline',side_effect=partial) as offline,patch.object(upgrade,'compose_up') as launch,
              patch.object(engine,'remove_stopped') as removed):
            result = rotation.tick(self.base,None,24)
            self.assertIn('not verified',result['errors']['bybit'])
            markets = result['exchanges']
            self.assertEqual(markets['bybit']['legacy_phase'],'buffer')
            self.assertEqual((markets['okx']['phase'],markets['okx']['legacy_phase']),('queued','finalized'))
            offline.side_effect = self.legacy_offline
            result = rotation.tick(self.base,None,24)
            self.assertFalse(result['errors'])
            self.assertEqual(result['exchanges']['bybit']['legacy_phase'],'finalized')
            self.assertEqual(offline.call_count,3)
            removed.assert_not_called()
            launch.assert_not_called()

    def test_wrong_stopped_marker_replaced_merger_or_restarted_worker_cannot_trigger_closure(self):
        # 封尾與實際角色必須同時吻合。若有席位復活，重新回到一般接手檢查。
        job = self.stalled_upgrade()
        p = self.old/'bybit/workers/A/sealed.json'
        original = read(p)
        roles = job['families']['bybit']['roles']
        items = {c['Id']:c for c in self.items}
        writer = items[roles['merge']['id']]
        tick = lambda: rotation.tick(self.base,None,24)
        with (patch.object(engine,'containers',return_value=self.items),patch.object(engine,'stop') as stop,
              patch.object(engine,'offline') as offline,patch.object(engine,'remove_stopped') as removed):
            archive = self.base/'merged/bybit/manifest.json'
            saved = read(archive)
            publish(archive,dict(saved,predecessor=dict(saved['predecessor'],path='other/bybit')))
            self.assertIn('archive identity changed',tick()['errors']['bybit'])
            publish(archive,saved)
            publish(p,dict(original,run_id='other'))
            self.assertIn('not sealed',tick()['errors']['bybit'])
            publish(p,original)
            os.utime(p,(original['boundary'],)*2)
            writer['Id'] = 'unregistered'
            self.assertIn('containers changed',tick()['errors']['bybit'])
            writer['Id'] = roles['merge']['id']
            items[roles['A']['id']]['State']['Running'] = True
            self.assertEqual(tick()['exchanges']['bybit']['legacy_phase'],'overlap')
            stop.assert_not_called()
            offline.assert_not_called()
            removed.assert_not_called()

    def test_stagger_never_registers_an_idle_pair_until_due(self):
        # 先替到期交易所掛載和啟動 A/B，這家未完成前不啟動第二家。
        journal = self.base/'.rotation.json'
        records = {ex:dict(phase='queued',due=i,roles={'merge':dict(image='id')})
                   for i,ex in enumerate(('bybit','okx'))}
        job = dict(families=records,old=str(self.middle),new=str(self.target),code=rotation.code_version(),
                   settings=upgrade.load_settings(),image='id')
        for ex in records:
            cohorts.attach(self.middle/ex,self.base/'merged'/ex,old.group_config(ex))
        with patch.object(rotation,'compose_up',return_value=0) as start:
            rotation.launch_next(job,journal)
            rotation.launch_next(job,journal)
            self.assertEqual(start.call_count,1)
            self.assertEqual(start.call_args.args[2],['bybit'])
            self.assertFalse((self.target/'okx').exists())
            records['bybit']['phase'] = 'complete'
            rotation.launch_next(job,journal)
            self.assertEqual(start.call_args.args[2],['okx'])
            self.assertEqual(upgrade.read_deployment(self.target/'release.json')['image'],'id')

    def test_all_03_pairs_survive_empty_collection(self):
        # 刻意完全無資料，仍須按 01 設定及 02 映射完整列出每個應對帳項目。
        from common.source_coverage import expected_sources
        compare = import_module('03_compare.03_compare_tardis')
        for family,count in zip(upgrade.FAMILIES,(32,32,32,12,8)):
            cfg = old.group_config(family)
            targets = expected_sources(dict(config=cfg),norm.mapper_for(family))
            meta = dict(started_us=MID,ended_us=MID+9,expected_sources=targets)
            source = self.base/family
            source.mkdir()
            publish(source/'normalization_report.json',dict(status='complete',inputs=[meta]))
            results = compare.compare(source,self.old,self.target/family,MID,MID+10)['results']
            self.assertEqual(len(results),count)
            self.assertEqual({r['symbol'] for r in results},{s for m in targets.values() for s in m['symbols']})
            self.assertTrue(all(r['assessment']=='missing_both' for r in results))

    def test_restarted_seat_cannot_borrow_old_verified_receipt(self):
        # 兩席都已持續收數十分鐘，B 在本次啟動前拿到的交付收據仍不可用。
        self.fresh()
        root = self.target/'binance'
        m = read(root/'manifest.json')
        roles = {s:dict(user=f'{os.getuid()}:{os.getgid()}') for s in ('A','B','merge')}
        state = dict(started=1,first_market_us=10000000,first_market_delivery=20)
        for slot in 'AB':
            folder = root/'workers'/slot
            folder.mkdir(parents=True)
            publish(folder/'health.json',state)
        verified = {m['run_id']+'/A':20,m['run_id']+'/B':19}
        report = self.archive/'_state/archive-health.json'
        publish(report,dict(verified_inputs=verified))
        issues = lambda now: rotation.overlap_issues(root,dict(overlap_seconds=600),m,now,roles)
        self.assertEqual(issues(700),['B: awaiting verified delivery from this worker process'])
        verified[m['run_id']+'/B'] = 20
        publish(report,dict(verified_inputs=verified))
        self.assertEqual(len(issues(605)),2)
        self.assertFalse(issues(700))

    def test_unconfirmed_replacement_keeps_both_generations(self):
        # 不足十分鐘與暖機收據不足都不能停止任一席，根據原交接紀錄繼續。
        record = dict(phase='overlap')
        job = dict(target=str(self.target),upgrade={})
        with (patch.object(upgrade,'confirm_target',return_value=['missing receipt']),
              patch.object(upgrade,'stop_binance') as stop):
            self.assertEqual(upgrade.step(self.base,job,'binance',record),['missing receipt'])
            stop.assert_not_called()
            self.assertEqual(record['phase'],'overlap')


class FinalizeTests(unittest.IsolatedAsyncioTestCase):
    async def test_all_producers_exit_before_final_seal(self):
        # 控制任務可能交付異常。取最後游標之前必須等它也停止。
        ready = asyncio.Event()
        async def control():
            # 模擬長時間發佈健康狀態，關停時才交付最後一筆事件。
            try:
                await asyncio.Event().wait()
            finally:
                ready.set()
        async def finish(sender):
            # 封尾開始的瞬間不得有活躍生產者。
            sender.cancel()
            await asyncio.gather(sender,return_exceptions=True)
            self.assertTrue(ready.is_set())
        stub = SimpleNamespace(sender=asyncio.Event().wait,watchdog=asyncio.Event().wait,
                               stop=asyncio.Event(),control_sender=control,rest_http=None,lines={},finish=finish)
        stub.stop.set()
        await worker.Worker.lifecycle(stub)

    def test_quiet_candidate_needs_durable_session_evidence(self):
        # 即使對席有正常訂閱，也不可只用 ACK 接替。
        f = dict(exchange='binance',channel='trade',symbol='GRTUSDT')
        args = (f,dict(session='new',subscribed=True,connected=True,last_activity_us=99000000),
                dict(subscribed=True,connected=True),8,9,old.config()['redundancy'],100,20)
        self.assertFalse(health.candidate_ready(*args))
        args[1].update(first_delivery=8,first_data_us=25000000)
        self.assertTrue(health.candidate_ready(*args))
        args[2]['connected'] = False
        self.assertFalse(health.candidate_ready(*args))
