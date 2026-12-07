"""以獨立 Docker 替身核對取證、跨版本辨識和回收失敗邊界。"""
from contextlib import ExitStack, redirect_stdout
import gzip
import hashlib
from importlib import import_module
from io import BytesIO, StringIO
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ops = import_module('01_collector.ops.container_logs')


class ContainerLogsTests(unittest.TestCase):
    def setUp(self):
        # 使用獨立資料根目錄；所有 Docker 控制命令都在記憶體中執行。
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.raw = Path(tmp.name).resolve() / 'raw'
        self.out = self.raw.parent / 'logs'
        self.data = self.raw / 'run' / 'okx'
        (self.data/'_state').mkdir(parents=True)
        self.out.mkdir()
        (self.data/'manifest.json').write_text(json.dumps(dict(status='running',config=dict(config_hash='group'))))
        self.roles = dict(active=[], candidate=None, retiring=None)
        self.save_roles()
        self.pool = {}
        self.removed = []
        self.contents = b'2026-12-01T00:00:00.000000001Z ERROR event=worker_storage_failed\nOSError: No space left on device\n'
        stack = ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(patch.object(ops, 'docker', side_effect=self.docker))
        stack.enter_context(redirect_stdout(StringIO()))

    def save_roles(self):
        # 以主管會寫出的格式發布已登記席位。
        (self.data/'_state/supervisor.json').write_text(json.dumps(self.roles))

    def add(self, n, role='worker', status='exited'):
        # 涵蓋舊 hash 名稱與新固定席位，辨識時須依賴入口及掛載。
        cid = f'{n:064x}'
        worker = cid[-12:]
        args = ['--root','/data','--worker-id',worker] if role == 'worker' else ['--output','/data']
        self.pool[cid] = dict(Id=cid, Name='/collector-013a3499-07313f-'+worker, Path='python',
                              Args=['-u',ops.ENTRY,role,*args], Image='sha256:test', Created='c', RestartCount=1,
                              Config=dict(Labels={'collector.group':'group','collector.worker':worker}),
                              Mounts=[dict(Source=str(self.data),Destination='/data',Type='bind')],
                              HostConfig=dict(LogConfig=dict(Type='json-file',Config={'max-file':'3'})),
                              State=dict(Status=status, StartedAt='start', FinishedAt='end', ExitCode=74,
                                         OOMKilled=False, Error='', Health={}))
        return cid

    def docker(self, command, *args):
        # 移除指令只接受已退出容器的完整 ID。
        if command == 'ps':
            self.assertEqual(args, ('-aq','--no-trunc'))
            return '\n'.join(self.pool)
        if command == 'inspect':
            return json.dumps([self.pool[args[-1]]])
        self.assertEqual(command, 'rm')
        cid, = args
        self.assertEqual(self.pool[cid]['State']['Status'],'exited')
        self.removed.append(cid)
        del self.pool[cid]
        return cid

    def run_ops(self, mode, listed=()):
        # 從掃描 Docker 到發布整份報告走同一條正式路徑。
        with patch.object(ops, 'log_stream', side_effect=lambda item: BytesIO(self.contents)) as stream:
            code = ops.run(self.raw,self.out,mode,listed)
        if mode == 'cleanup':
            stream.assert_not_called()
        self.assertEqual(code, 0)
        return json.loads((self.out/(mode+'.json')).read_text())

    def test_full_collection_and_repeatable_cleanup(self):
        # 跨專案取回舊 worker、主管及不健康的現役席位；只回收已退出且已退役者。
        old = self.add(1)
        live = self.add(2,'capture','running')
        self.pool[live]['State']['Health'] = dict(Status='unhealthy',Log=[{'Output':'REST late'}])
        supervisor = self.add(3,'cluster')
        other = self.add(4)
        self.pool[other]['Args'] = ['-c','print(1)',ops.ENTRY]
        (self.data/'supervisor.log.3').write_bytes(self.contents)
        orphan = self.raw/'older'/'bybit'
        orphan.mkdir(parents=True)
        (orphan/'manifest.json').write_text('{}')
        (orphan/'collector.log').write_bytes(b'old file')
        report = self.run_ops('collect')
        self.assertEqual(report['docker_logs_saved'],3)
        self.assertEqual(self.removed,[])
        self.assertEqual(report['findings']['unhealthy'][self.pool[live]['Name'][1:]]['Output'],'REST late')
        self.assertEqual(report['findings']['cause_mentions']['no space left on device']['containers'],3)
        self.assertEqual({r['path'] for r in report['host_files']},
                         {'run/okx/supervisor.log.3','run/okx/_state/supervisor.json','older/bybit/collector.log'})
        cleanup = self.run_ops('cleanup')
        self.assertEqual(cleanup['docker_logs_saved'],0)
        self.assertNotIn('REST late',json.dumps(cleanup))
        self.run_ops('cleanup')
        self.assertEqual(self.removed,[old])
        self.assertIn(supervisor,self.pool)
        self.contents = b'later Docker rotation\n'
        second = self.run_ops('collect')
        self.assertEqual(second['previously_archived_ids'],[old])
        self.assertEqual(len(list((self.out/'containers'/live).glob('*.log.gz'))),2)

    def test_pending_roles_bind_scope_and_isolation(self):
        # 隔離舊身分後仍保留可從主機補交的 spool；現役、隔離前及身分不明者一律保留。
        ids = [self.add(i) for i in range(1,8)]
        workers = [cid[-12:] for cid in ids]
        self.roles.update(active=[workers[0]],candidate=dict(worker=workers[1]),retiring=dict(worker=workers[2]),
                          storage_incidents={workers[4]:dict(isolated=True)})
        self.save_roles()
        for worker in workers[3:5]:
            (self.data/'_spool'/worker).mkdir(parents=True)
        self.pool[ids[5]]['Config']['Labels']['collector.group'] = 'other'
        self.pool[ids[6]]['Mounts'][0]['Source'] = str(self.raw.parent/'outside')
        self.pool[ids[4]]['HostConfig']['LogConfig']['Type'] = 'none'
        report = self.run_ops('cleanup')
        self.assertEqual(self.removed,[ids[4]])
        self.assertTrue((self.data/'_spool'/workers[4]).is_dir())
        self.assertFalse((self.out/'containers').exists())
        self.assertEqual(report['decisions'],dict(supervisor_seat=3,pending_worker_recovery=1,removed=1,
                                                  unverified_worker=1,scope_unverified=1))
        missing = 'a'*12
        report = self.run_ops('collect',[ids[6],missing])
        self.assertEqual(report['listed_missing'],[missing])
        self.assertTrue((self.out/'containers'/ids[6]/'latest.json').is_file())

    def test_complete_docker_stream_and_failure(self):
        # 手動匯出涵蓋 stdout 與 stderr。讀取失敗時保留先前的完整收據。
        cid = self.add(1)
        popen = subprocess.Popen
        codes = iter([0,1])
        def process(args, **kwargs):
            # 真正 Docker 命令應無期間及筆數限制，保留 stdout 與 stderr。
            self.assertEqual(args,['docker','logs','--timestamps',cid])
            code = next(codes)
            return popen([sys.executable,'-c',f'import os;os.write(1,b"out\\n");os.write(2,b"err\\n");exit({code})'],**kwargs)
        with patch.object(ops.subprocess,'Popen',side_effect=process):
            item = ops.inspect_container(cid)
            row = ops.handle(item,self.raw,self.out,'collect')
            folder = self.out/'containers'/cid
            self.assertEqual(gzip.decompress(next(folder.glob('*.log.gz')).read_bytes()),b'out\nerr\n')
            self.assertEqual(row['log']['bytes'],8)
            self.assertEqual(row['log']['sha256'],hashlib.sha256(b'out\nerr\n').hexdigest())
            self.assertIn('error',ops.handle(item,self.raw,self.out,'collect'))
            self.assertEqual(json.loads((folder/'latest.json').read_text()),row)
        self.assertEqual(self.removed,[])

    def test_changes_errors_and_finalized_fixed_services(self):
        # 角色改動或重啟時延後回收。手動匯出另驗證 gzip 的完整性。
        cid = self.add(1)
        item = ops.inspect_container(cid)
        with patch.object(ops,'log_stream',side_effect=lambda i: BytesIO(self.contents)):
            self.pool[cid]['RestartCount'] += 1
            self.assertEqual(ops.handle(item,self.raw,self.out,'cleanup')['decision'],'changed_during_collection')
            with patch.object(ops.gzip,'open',return_value=BytesIO(b'corrupt')):
                self.assertIn('error',ops.handle(item,self.raw,self.out,'collect'))
            self.assertEqual(self.removed,[])
            self.roles['active'] = [cid[-12:]]
            self.save_roles()
            fixed = self.add(2,'capture')
            self.assertEqual(ops.retirement(ops.inspect_container(fixed), self.raw),'batch_not_finalized_or_one_off')
            (self.data/'manifest.json').write_text('{"status":"stopped","config":{"config_hash":"group"}}')
            self.assertEqual(ops.handle(ops.inspect_container(fixed),self.raw,self.out,'cleanup')['decision'],'removed')
        self.assertEqual(self.removed,[fixed])

    def test_read_failure_and_newly_claimed_seat(self):
        # 日誌讀取錯誤記入匯出報告。主管重新登記席位時延後回收。
        cid = self.add(1)
        item = ops.inspect_container(cid)
        error = b'Error from daemon in stream: corrupt Docker log\n'
        with patch.object(ops,'log_stream',return_value=BytesIO(self.contents + error)):
            self.assertIn('corrupt Docker log',ops.handle(item,self.raw,self.out,'collect')['error'])
        item['log_driver'] = 'none'
        self.assertIn('driver is none',ops.handle(item,self.raw,self.out,'collect')['error'])
        self.assertFalse((self.out/'containers'/cid/'latest.json').exists())
        def reclaim(_):
            # 容器 ID 相同，主管在核對期間已把它列回輪替角色。
            self.roles['candidate'] = dict(worker=cid[-12:])
            self.save_roles()
            return item
        with patch.object(ops,'inspect_container',side_effect=reclaim):
            self.assertEqual(ops.handle(item,self.raw,self.out,'cleanup')['decision'],'changed_during_collection')
        self.assertEqual(self.removed,[])
