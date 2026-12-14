"""核對預設命令、批次重試與每天一個混合檔的正式介面。"""
from contextlib import closing, redirect_stdout
import gzip
from importlib import import_module
from io import StringIO
import json
from pathlib import Path
import shutil
import subprocess
import sys
from types import SimpleNamespace
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from test_channel_archive import DAY, capture, csv_bytes, merge, norm, old, ready

cli = import_module('01_collector.01_collect')
launch = import_module('01_collector.deploy.launch')
settings = import_module('01_collector.runtime.redundancy')


class CollectorDefaultsTests(unittest.TestCase):
    def setUp(self):
        # 所有啟動、快照與測試行情都使用獨立目錄。
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()

    def plan(self, *args):
        # 從正式 CLI 解析結果，也檢查無需連交易所即可預檢。
        with redirect_stdout(StringIO()) as output:
            self.assertEqual(cli.main(['plan',*args]),0)
            return json.loads(output.getvalue())

    def test_default_and_filtered_plan(self):
        # 預設全收四幣八市場，選幣時仍按各家的原生商品命名。
        plan = self.plan()
        expected = {'binance':(48,12),'bybit':(32,8),'okx':(48,12),'coinbase':(12,3),'upbit':(8,2)}
        self.assertEqual({k:(p['sources'],p['websocket_groups']) for k,p in plan.items()},expected)
        config = json.loads((settings.COLLECTOR_ROOT/'settings.json').read_bytes())
        self.assertEqual(config['tokens'],['BTC','ETH','SOL','GRT'])
        markets = {m:v for family in plan.values() for m,v in family['markets'].items()}
        self.assertEqual({m:v['channels'] for m,v in markets.items()},config['markets'])
        self.assertTrue(all(len(v['symbols'])==4 for v in markets.values()))
        short = self.plan('--symbols','GRT','--markets','okex-swap','upbit')
        self.assertEqual(short['okx']['markets']['okex-swap']['symbols'],['GRT-USDT-SWAP'])
        self.assertEqual(short['upbit']['markets']['upbit']['symbols'],['KRW-GRT'])
        self.assertEqual(set(short),{'okx','upbit'})
        with self.assertRaises(ValueError):
            settings.load_settings(symbols=['GRR'])
        with self.assertRaises(ValueError):
            settings.load_settings(markets=['unknown'])

    def test_host_manifest_accepted_by_docker_layout(self):
        # 用 Dockerfile 的目錄結構啟動獨立 Python，讓主機與容器各自讀取來源及計算指紋。
        step = settings.COLLECTOR_ROOT.parent
        app = self.root / 'app'
        for folder in ('01_collector', 'common'):
            shutil.copytree(step / folder, app / 'step2' / folder,
                            ignore=shutil.ignore_patterns('output', '__pycache__'))
        shutil.copyfile(step.parent/'.dockerignore',app/'.dockerignore')
        shutil.copytree(step.parent / 'exchange_info', app / 'exchange_info')
        data = self.root / 'data'
        for family in settings.FAMILIES:
            capture.initialize_run(data / family, settings.group_config(family))
        script = """
from importlib import import_module
from pathlib import Path
import sys
settings = import_module('01_collector.runtime.redundancy')
state = import_module('01_collector.runtime.state')
for family in settings.FAMILIES:
    state.initialize_run(Path(sys.argv[1]) / family, settings.group_config(family))
"""
        command = [sys.executable, '-B', '-c', script, str(data)]
        result = subprocess.run(command, cwd=app / 'step2', text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        # 來源內容被換掉時仍須拒絕沿用主機已登記的批次。
        with (app / 'exchange_info/binance.json').open('a') as file:
            file.write('\n')
        result = subprocess.run(command, cwd=app / 'step2', text=True, capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('incompatible capture run', result.stderr)

    def test_bare_start_retry_and_new_batch(self):
        # 從無參數入口啟動，Compose 部分失敗及重啟都沿用批次；配置變更需另一目錄。
        with patch.object(launch,'COLLECTOR_ROOT',self.root), patch.object(launch.subprocess,'run') as docker:
            docker.side_effect = [SimpleNamespace(returncode=n) for n in (0,1,0,0,0,0,0,0)]
            with redirect_stdout(StringIO()):
                self.assertEqual(cli.main([]),1)
                self.assertEqual(cli.main([]),0)
                commands = docker.call_args_list
                self.assertEqual(commands[0],commands[2])
                self.assertEqual(commands[1],commands[3])
                env = commands[1].kwargs['env']
                deploy = self.root/'deploy'
                for key in ('DATA_ROOT','MERGED_ROOT','RAW_ROOT','QUOTA_BINANCE'):
                    self.assertFalse(Path(env[key]).is_absolute())
                run = (deploy/env['DATA_ROOT']).resolve()
                self.assertTrue(all((run/ex).is_dir() for ex in ('binance','bybit','okx','coinbase','upbit')))
                self.assertEqual(commands[3].args[0][-10:],[f'{ex}-{slot}' for ex in ('binance','bybit','okx','coinbase','upbit') for slot in ('a','b')])
                self.assertEqual((deploy/env['MERGED_ROOT']).resolve(),run.parent/'merged')
                self.assertTrue((run/'binance').is_symlink())
                self.assertEqual(commands[4].args[0][-8:],['up','-d','--no-build','binance','bybit','okx','coinbase','upbit'])
                self.assertEqual(json.loads((run/'settings.json').read_bytes()),settings.load_settings())
                with self.assertRaisesRegex(ValueError,'settings changed'):
                    launch.start_stack(settings.load_settings(symbols=['ETH']),{'bybit':{}},None)
                self.assertEqual(cli.main(['start','--output',str(self.root/'next'),'--symbols','GRT']),0)
            self.assertNotEqual(commands[1].args[0][5],docker.call_args.args[0][5])
            self.assertEqual(json.loads((self.root/'next/settings.json').read_bytes())['tokens'],['GRT'])
            self.assertEqual(Path(json.loads((run.parent/'.active-run.json').read_bytes())['path']),Path(run.name))

    def test_start_rejects_foreign_and_stopped_batch(self):
        # 消失、已結案或不屬於這個啟動器的目錄皆不交給 Docker。
        config = settings.load_settings()
        foreign = self.root/'archive'
        foreign.mkdir()
        (foreign/'manifest.json').write_text('{}')
        with patch.object(launch,'COLLECTOR_ROOT',self.root), patch.object(launch.subprocess,'run') as docker:
            with self.assertRaisesRegex(ValueError,'empty directory'):
                launch.start_stack(config,{'binance':{}},foreign)
            parent = self.root/'output/raw'
            run, _ = launch.batch_directory(parent/'.active-run.json',None,config)
            (run/'binance').mkdir()
            (run/'binance/manifest.json').write_text('{"status":"stopped"}')
            with self.assertRaisesRegex(ValueError,'finalized'):
                launch.start_stack(config,{'binance':{}},run)
            (parent/'.active-run.json').write_text(json.dumps({'path':str(self.root/'missing')}))
            with self.assertRaisesRegex(ValueError,'missing'):
                launch.start_stack(config,{'binance':{}},None)
            docker.assert_not_called()

    def test_daily_mixes_spot_perpetual_assets_and_channels(self):
        # 同一個實體檔保留各市場和商品，晚來的副本重試後仍只有一筆。
        run = self.root/'binance'
        capture.initialize_run(run,settings.group_config('binance'))
        spot = old.event('trade',1,'binance',(DAY+1)*10**6)
        future = old.event('ticker',2,local=(DAY+2)*10**6)
        future.update(symbol='ETHUSDT',raw=future['raw'].replace('BTCUSDT','ETHUSDT').replace('btcusdt','ethusdt'))
        ready(run,'A',[spot,future],DAY+60)
        ready(run,'B',[dict(spot,local_timestamp=spot['local_timestamp']+1)],DAY+60)
        merge.merge_once(run,finalize=True)
        path, = (run/'archive').glob('*.jsonl.gz')
        self.assertEqual(path.name,'2024-01-01.jsonl.gz')
        with gzip.open(path,'rt') as stream:
            rows = [(r['seq'],r['exchange'],r['symbol'],r['channel']) for r in map(json.loads,stream)]
        self.assertEqual(rows,[(1,'binance','BTCUSDT','trade'),(2,'binance-futures','ETHUSDT','ticker')])
        with closing(sqlite3.connect(run/'archive/catalog.sqlite')) as db:
            self.assertEqual(db.execute('SELECT rows,bytes FROM days').fetchone(),(2,path.stat().st_size))
        output = self.root/'normalized'
        self.assertEqual(norm.replay(norm.mapper_for('binance'),run,output)['raw_records'],2)
        self.assertTrue(csv_bytes(output))
        self.assertFalse(list((run/'workers').rglob('*.jsonl')))

    def test_old_writer_layout_refused_before_consuming_input(self):
        # 新寫入器拒絕續寫舊布局，原 worker 的封段仍可由原版處理。
        run = self.root/'old'
        config = settings.group_config('binance')
        capture.initialize_run(run,config)
        path = run/'manifest.json'
        old.atomic_json(path,dict(json.loads(path.read_bytes()),archive_layout_version=1))
        segment = ready(run,'A',[old.event()],DAY)
        with self.assertRaises(ValueError):
            capture.initialize_run(run,config)
        with self.assertRaises(ValueError):
            merge.merge_once(run)
        old.atomic_json(path,dict(json.loads(path.read_bytes()),archive_layout_version=2,identity={}))
        with self.assertRaisesRegex(ValueError,'configuration mismatch'):
            merge.merge_once(run)
        self.assertTrue(segment.is_file())
        self.assertFalse((run/'archive/catalog.sqlite').exists())
