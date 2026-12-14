"""用真實 CLI、隔離 checkout、真實交接檔和離線 Docker 替身驗證跨版本換批。"""
from importlib import import_module
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from test_continuous_archive import container, publish, read, rotation

controller = import_module('01_collector.deploy.controller')
launch = import_module('01_collector.deploy.launch')
snapshot = import_module('01_collector.deploy.snapshot')
state = import_module('01_collector.runtime.state')

DOCKER = """#!/bin/sh
echo "$*" >> "$FIX/commands"
case "$1" in
  ps) echo seats ;;
  inspect) cat "$FIX/inventory" ;;
  image) test -f "$FIX/$5" || exit 1
         echo "sha256:$5" ;;
  compose)
    echo "$3|$DATA_ROOT|$COLLECTOR_IMAGE|$RAW_ROOT|$QUOTA_BINANCE" >> "$FIX/mounts"
    if test "$6" = build
    then
      test -z "$INTERRUPT" || exit 8
      touch "$FIX/$5-collector"
    fi ;;
  network) test "$2" = ls || exit 9 ;;
  *) exit 10 ;;
esac
"""


class ControllerTests(unittest.TestCase):
    def setUp(self):
        # 替身只在測試的環境變數中可見，任何停止、刪除或未預期的命令會直接失敗。
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name).resolve()
        self.step = self.base/'copy/step2'
        self.raw = self.step/'01_collector/output/raw'
        self.raw.mkdir(parents=True)
        self.journal = self.raw/'.rotation.json'
        self.active = self.raw/'.active-run.json'
        (self.base/'docker').write_text(DOCKER)
        (self.base/'docker').chmod(0o700)
        publish(self.base/'inventory', [])
        self.env = dict(FIX=str(self.base), PATH=str(self.base)+os.pathsep+os.environ['PATH'])

    def checkout(self):
        # 複製到獨立目錄再模擬 pull，絕不變動使用者的工作樹或真實資料。
        for key, data in snapshot.local_files():
            dest = self.step.parent/key
            dest.parent.mkdir(exist_ok=True, parents=True)
            dest.write_bytes(data)
        (self.step/'01_collector/.env').write_text('TEST=secret')
        (self.raw/'history.json').write_text('[]')

    def inventory(self, root):
        # 假容器也必須符合實際的執行命令、角色、專案和合併器掛載。
        roles = []
        release = state.read_deployment(root/'release.json')
        for ex in rotation.FAMILIES:
            roles.extend(container(release['project'],ex+'-'+slot.lower(),root/ex,
                                   'capture','--exchange',ex,'--slot',slot,'--output','/data') for slot in ('A','B'))
            roles.append(container(release['merger_project'],ex,Path(release['merged'])/ex,
                                   'merge-once','--input','/data','--follow'))
        publish(self.base/'inventory', roles)

    def start(self, code):
        # 以正式啟動器建立五家的連續歸檔、相對路徑及前一批的程式身分。
        self.checkout()
        settings = rotation.load_settings()
        root, _ = launch.batch_directory(self.active, self.raw/'old', settings, image_code=code)
        launch.layout(root, rotation.FAMILIES, settings, image_code=code)
        publish(self.active, dict(path=root.name))
        self.inventory(root)
        return root

    def cli(self, *args, failure=None, **env):
        # 走原有主機命令列，隔離子程序、錯誤結束碼和單行 JSON 均須可用。
        cmd = [sys.executable,'-B','01_collector/01_collect.py','rotate',*map(str,args)]
        result = subprocess.run(cmd, cwd=self.step, env={**os.environ, **self.env, **env},
                                capture_output=True, text=True, timeout=30)
        if failure:
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(failure, result.stderr)
            return
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def finish(self, first):
        # 在每次啟動後模擬已通過該家的退役驗收，檢查其餘四家嚴格沿用同一輪設定與映像。
        for ex in sorted(rotation.FAMILIES):
            result = self.cli()
            self.assertEqual(result['errors'], {})
            self.assertEqual(result['exchanges'][ex]['phase'], 'overlap')
            job = read(self.journal)
            for key in ('new','controller','code','project','image'):
                self.assertEqual(job[key], first[key])
            job['families'][ex]['phase'] = 'complete'
            publish(self.journal, job)
        self.assertEqual(self.cli()['status'], 'complete')
        self.assertFalse(self.journal.exists())
        self.assertEqual(read(self.active)['path'], first['new'])

    def test_daily_and_auto_only_pin_collector(self):
        # 02、文件及新設定不會觸發自動發版，同版滿期的席位只換 cohort。
        old = self.start(rotation.code_version())
        (self.step/'01_collector/settings.json').write_text('{}')
        (self.step/'01_collector/README.md').write_text('測試文件')
        (self.step/'02_normalize_tardis/test_fixture.py').write_text('# 測試隔離')
        self.assertEqual(self.cli()['status'],'collecting')
        path = old/'binance/manifest.json'
        publish(path,dict(read(path),started_us=int((time.time()-87000)*1e6)))
        self.cli()
        job = read(self.journal)
        self.assertEqual(job['image'],'image')
        new = self.raw/job['new']
        self.assertEqual(read(old/'settings.json'),read(new/'settings.json'))
        before,after = (read(r/'binance/manifest.json') for r in (old,new))
        self.assertEqual(after['run_id'],before['run_id'])
        self.assertNotEqual(after['cohort_id'],before['cohort_id'])
        self.assertNotIn(' build collector',(self.base/'commands').read_text())

    def test_require_writer_report_after_start_and_restart(self):
        # 切回舊映像或重新啟動後的容器不能借用前一個程序留下的綠燈。
        old = self.start(rotation.code_version())
        path = self.raw/'merged/binance/_state/archive-health.json'
        publish(path,dict(ok=True,updated=100))
        self.assertFalse(rotation.writer_report(old/'binance',{},101))
        self.assertFalse(rotation.writer_report(old/'binance',dict(started_at=101),90))
        self.assertTrue(rotation.writer_report(old/'binance',dict(started_at=95),90))

    def test_restore_unhealthy_merger_preserves_seats(self):
        # 只有換版後長期不健康的合併器可回退，仍由同專案接手，且冷卻後再試。
        job = dict(stagger=True,image='new',new=str(self.raw/'target'),project='p')
        record = dict(phase='overlap',roles={'merge':dict(image='old')},launched_at=time.time()-400)
        with patch.object(rotation.engine,'containers',return_value=[]), patch.object(
                rotation.engine,'running_roles',return_value={}),patch.object(launch,'restore_writer') as restore:
            rotation.monitor_writer(job,'binance',record,self.journal)
            restore.assert_not_called()
            record['failed_since'] -= 181
            rotation.monitor_writer(job,'binance',record,self.journal)
            restore.assert_called_once_with(Path(job['new']),'binance',record['roles']['merge'])
        self.assertEqual(record['phase'],'queued')
        self.assertGreater(job['retry_at'],time.time())

    def test_interrupted_build_then_pull_and_next_round(self):
        # 寫入決策後建置失敗。更新後故意讓工作樹的交接模組無法匯入，整輪仍可完成。
        old = self.start('earlier')
        # 程式變更即使未到 24 小時亦須自動更新；模擬失敗冷卻期結束。
        self.assertFalse(snapshot.store(self.raw).exists())
        self.cli(failure='non-zero exit status', INTERRUPT='1')
        self.assertIn('retry_at', self.cli())
        publish(self.journal,dict(read(self.journal),retry_at=0))
        original = read(self.journal)
        self.assertIsNone(original['image'])
        frozen = snapshot.verified(self.raw, original['controller'])
        self.assertFalse((frozen/'01_collector/output').exists())
        self.assertFalse((frozen/'01_collector/.env').exists())
        deploy = self.step/'01_collector/deploy'
        (deploy/'rotate.py').write_text("raise RuntimeError('wrong checkout')")
        (deploy/'compose.yaml').write_text('invalid')
        self.assertEqual(self.cli()['exchanges']['binance']['phase'], 'overlap')
        first = read(self.journal)
        self.assertEqual(first['new'], original['new'])
        new = self.raw/first['new']
        self.assertEqual(read(new/'release.json')['controller'], original['controller'])
        self.assertEqual(first['image'], 'sha256:'+first['project']+'-collector')
        self.finish(first)
        self.assertEqual((self.base/'commands').read_text().count(' build collector'), 2)
        for line in (self.base/'mounts').read_text().splitlines():
            yaml,data,image,raw,quota = line.split('|')
            base = (self.step/yaml).parent
            self.assertEqual(base.resolve(), frozen/'01_collector/deploy')
            self.assertEqual((base/data).resolve(), new)
            if image:
                self.assertEqual(image, first['image'])
                self.assertEqual((base/raw).resolve(), self.raw)
            if quota:
                self.assertEqual((base/quota).resolve(), self.raw/'merged/binance/_state')
        self.checkout()
        with (deploy/'rotate.py').open('a') as stream:
            stream.write('\n# 下一輪才套用的新版本。\n')
        self.inventory(new)
        self.assertEqual(self.cli('--from', old)['status'], 'complete')
        self.cli('--from', new)
        second = read(self.journal)
        for key in ('new','code','controller','image'):
            self.assertNotEqual(second[key], first[key])
        self.assertEqual((self.base/'commands').read_text().count(' build collector'), 3)

    def test_same_version_reuses_image_and_rejects_corrupt_or_missing_controller(self):
        # 未變更版本應沿用現役映像。若保存內容遭改動，絕不能以當前版本替代或呼叫 Docker。
        old = self.start(rotation.code_version())
        self.cli('--from',old)
        job = read(self.journal)
        self.assertEqual(job['image'], 'image')
        ref = job['controller']
        source = snapshot.verified(self.raw, ref)
        self.assertEqual(ref, snapshot.save(self.raw, job['code']))
        commands = (self.base/'commands').read_bytes()
        self.assertNotIn(b' build ', commands)
        before = self.journal.read_bytes()
        with state.exclusive(self.raw/'.launch.lock'):
            self.assertEqual(self.cli(), dict(status='busy'))
        self.cli('--from',self.raw/'unrelated', failure='--from differs')
        path = source/'01_collector/ops/container_logs.py'
        prior = path.read_bytes()
        path.write_bytes(b'raise RuntimeError("untrusted code")')
        self.cli(failure='checksum mismatch')
        path.write_bytes(prior)
        extra = source/'common/injected.py'
        extra.symlink_to(path)
        self.cli(failure='unexpected rotation file')
        extra.unlink()
        source.parent.rename(source.parent.with_name('missing'))
        self.cli(failure='restore the saved version')
        self.assertEqual(before, self.journal.read_bytes())
        self.assertEqual(commands, (self.base/'commands').read_bytes())
        self.assertEqual(read(self.active)['path'], old.name)

    def test_legacy_coinbase_buffer_uses_verified_git_source_once(self):
        # 已完成兩家、Coinbase 正在等待封尾，另外兩家仍排隊。缺少歷史物件時也要安全拒絕。
        old,new = '20261213T123901Z-f5c2fed2','20261214T124001Z-4c71c65b'
        code = 'ced26fe39894f9cd3591514617803063df7eae01957d25874df5e49128a00863'
        image = 'sha256:163c215dbae854b99152b0bdc1c383c0687327c8c17efa4a7e3ecace146396f1'
        (self.raw/old/'coinbase').mkdir(parents=True)
        (self.raw/new).mkdir()
        publish(self.raw/old/'coinbase/manifest.json', dict(run_id='registered'))
        publish(self.raw/new/'release.json', dict(code=code, image=image, project='current'))
        publish(self.active, dict(path=old))
        families = {ex:dict(phase='complete' if ex in ('binance','bybit') else 'queued',due=10)
                    for ex in rotation.FAMILIES}
        families['coinbase'].update(phase='buffer', old_id='registered', roles={'A':{'project':'old'}},
                                    after=time.time()+300, due=0)
        publish(self.journal, dict(code=code, old=old, new=new, project='current', image=image,
                                   stagger=True, families=families))
        before = self.journal.read_bytes()
        with patch.dict(os.environ, self.env):
            git = shutil.which('git')
            if not git or subprocess.run([git,'-C',snapshot.SOURCE,'cat-file','-e',snapshot.LEGACY[code]],
                                         capture_output=True).returncode:
                with self.assertRaisesRegex(ValueError, 'restore the original release'):
                    controller.rotate(parent=self.raw)
                self.assertEqual(before, self.journal.read_bytes())
                return
            result = controller.rotate(parent=self.raw)
            self.assertEqual(result['errors'], {})
            self.assertIn('300-second', result['exchanges']['coinbase']['waiting'][0])
            self.assertEqual({k:v['phase'] for k,v in result['exchanges'].items()},
                             {k:v['phase'] for k,v in families.items()})
            pinned = read(self.journal)
            self.assertEqual(pinned['controller']['code'], code)
            self.assertEqual(read(self.raw/new/'release.json')['controller'], pinned['controller'])
            with patch.object(snapshot,'legacy_files', side_effect=AssertionError):
                self.assertEqual(controller.rotate(parent=self.raw), result)
            self.assertEqual((pinned['old'], pinned['new'], pinned['image']), (old,new,image))

    def test_refuses_unknown_history_and_untrusted_paths(self):
        # 未知的歷史版本及外部路徑不可執行，也不可改寫尚未核對的交接。
        code = 'a'*64
        for attrs in ({}, dict(controller=dict(schema=1,sha256='../evil',code=code))):
            publish(self.journal, dict(code=code,old='old',new='new',**attrs))
            before = self.journal.read_bytes()
            with self.assertRaisesRegex(ValueError, 'no matching|invalid rotation'):
                controller.rotate(parent=self.raw)
            self.assertEqual(self.journal.read_bytes(), before)
        self.assertFalse((self.base/'commands').exists())
