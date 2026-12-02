"""驗收固定 worker 的安全回收、逐原文的歸檔與五家實際 mapper 的結果。"""
from contextlib import closing
import asyncio
import gzip
import hashlib
import importlib
import json
from pathlib import Path
import shutil
import sqlite3
import sys
import tempfile
import time
import unittest
from unittest.mock import patch
import test_redundancy as old
from common.channel_archive import archive_sources
from common.segments import open_sealed, sealed_snapshot

archive = importlib.import_module('01_collector.storage.archive.channels')
merge = importlib.import_module('01_collector.storage.segments.merge')
sealer = importlib.import_module('01_collector.storage.segments.worker')
capture = importlib.import_module('01_collector.runtime.capture')
norm = importlib.import_module('02_normalize_tardis.normalization')
Spool = importlib.import_module('01_collector.storage.delivery').Spool
DAY = 1704067200
MARKETS = [('binance','binance-futures','trade','BTCUSDT'),('bybit','bybit','publicTrade','BTCUSDT'),
           ('okx','okex','trades-all','BTC-USDT'),('coinbase','coinbase','matches','BTC-USD'),
           ('upbit','upbit','trade','KRW-BTC')]


def native(family, market, channel, symbol, num, received):
    # 原生事件時間固定，接收時間可獨立跨日；五家的交易都能產生實際 CSV 列。
    _, payload = old.RuntimeTests.fixture(None,market,num)
    if family == 'bybit':
        payload['ts'] = DAY*1000+num
        payload['data'][0].update(S='Buy',T=DAY*1000+num)
    if family == 'okx':
        payload['data'][0].update(side='buy',ts=str(DAY*1000+num))
    if family == 'coinbase':
        payload.update(side='buy',time='2024-01-01T00:00:01Z')
    if family == 'upbit':
        payload.update(ask_bid='ASK',trade_timestamp=DAY*1000+num)
    return dict(old.event(local=received), exchange=market,channel=channel,symbol=symbol,raw=json.dumps(payload))


def ready(root, slot, records, boundary, age=305, first=1):
    # 直接製造原子發布後的兩個檔，調整封段時刻可驗證實際緩衝門檻。
    folder = root/'workers'/slot
    folder.mkdir(parents=True,exist_ok=True)
    path = folder/f'{first:020d}.jsonl'
    lines = b''.join(json.dumps(dict(r,delivery_sequence=i)).encode()+b'\n' for i,r in enumerate(records,first))
    last = first+len(records)-1
    if records:
        path.write_bytes(lines)
        old.atomic_json(path.with_suffix('.ready'),dict(worker=slot,first=first,last=last,boundary=boundary,
                        closed=time.time()-age,sha256=hashlib.sha256(lines).hexdigest()))
    old.atomic_json(folder/'sealed.json',dict(worker=slot,boundary=boundary,last=last,stopped=True))
    return path


def csv_bytes(root):
    # 比較檔名、表頭、列順序和每個欄位的序列化位元組。
    return {p.relative_to(root): p.read_bytes() for p in root.rglob('*.csv')}


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        # 全部資料用獨立測試目錄，原有採集批次完全保留。
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()

    def start(self, root, family='binance'):
        # 共用實際啟動程式建立可恢復的固定席位批次。
        config = old.config(family)
        capture.initialize_run(root,config,'fixture')
        return config

    def test_five_markets_match_legacy_and_portable_replay(self):
        # 由相同交付順序跑舊的即時整合和新的分段整合，再逐檔比對兩份 02 輸出。
        for family,market,channel,symbol in MARKETS:
            with self.subTest(family=family):
                base = self.root/family
                root, legacy = base/'new',base/'old'
                config = self.start(root,family)
                records = [native(family,market,channel,symbol,n,DAY*10**6+i) for i,n in enumerate((1,1,2,3))]
                ready(root,'A',records[::2],DAY+60)
                ready(root,'B',records[1::2],DAY+60)
                result = merge.merge_once(root,finalize=True)
                self.assertEqual(result['cleaned'],2)
                self.assertEqual(result['verified_through_seq'],3)
                with closing(old.MergeStore(legacy,config)) as store:
                    for i,r in enumerate(records):
                        idx = i//2+1
                        old.send(store,'AB'[i%2],[dict(r,delivery_sequence=idx)],start=idx)
                shutil.copy2(root/'manifest.json',legacy/'manifest.json')
                self.assertEqual(list(old.read_records(root)), list(old.read_records(legacy)))
                paths = list((root/'archive').rglob('*.jsonl.gz'))
                self.assertEqual([p.name for p in paths],[f'{market}_{channel}_2024-01-01_p001.jsonl.gz'])
                self.assertEqual([json.loads(l)['seq'] for l in gzip.decompress(paths[0].read_bytes()).splitlines()],[1,2,3])
                self.assertEqual(list((root/'workers').rglob('*.jsonl')),[])
                portable = base/'backup'
                shutil.copytree(root/'archive',portable/'archive')
                shutil.copy2(root/'manifest.json',portable/'manifest.json')
                mapper = norm.mapper_for(family)
                a = norm.replay(mapper,legacy,base/'csv-old')
                b = norm.replay(mapper,portable,base/'csv-new',batch_size=1)
                self.assertEqual((a['rows'],a['recovery_warnings']), (b['rows'],[]))
                self.assertEqual(sum(b['rows'].values()),3)
                self.assertEqual(csv_bytes(base/'csv-old'),csv_bytes(base/'csv-new'))
                self.assertEqual(merge.merge_once(root)['cleaned'],0)

    def test_buffer_missing_peer_partial_corrupt_and_retry(self):
        # 缺另一席、未滿緩衝、有部分檔及校驗不合，均不能刪除任一 worker 原文。
        self.start(self.root)
        a = ready(self.root,'A',[old.event(number=1)],DAY)
        self.assertEqual(merge.merge_once(self.root)['waiting_for'],['B'])
        b = ready(self.root,'B',[old.event(number=2)],DAY,age=170)
        alien = b.with_suffix('.jsonl.part')
        alien.write_text('unfinished')
        self.assertEqual(merge.merge_once(self.root,180)['groups'],0)
        self.assertTrue(a.exists() and b.exists())
        b = ready(self.root,'B',[old.event(number=2)],DAY,age=200)
        self.assertEqual(merge.merge_once(self.root,300)['groups'],0)
        good = b.read_bytes()
        b.write_bytes(good.replace(b'"ws"',b'"xx"'))
        with self.assertRaisesRegex(ValueError,'SHA-256'):
            merge.merge_once(self.root,180)
        self.assertTrue(a.exists() and b.exists())
        b.write_bytes(good)
        with patch.object(archive,'verify',side_effect=OSError('injected disk failure')):
            with self.assertRaisesRegex(OSError,'disk failure'):
                merge.merge_once(self.root,180)
        self.assertTrue(a.exists() and b.exists())
        result = merge.merge_once(self.root,180)
        self.assertEqual((result['cleaned'],result['verified_through_seq']),(2,2))
        self.assertFalse(a.exists() or b.exists())
        self.assertTrue(alien.exists())
        with self.assertRaises(ValueError):
            merge.merge_once(self.root,179)

    def test_restart_after_archive_commit_rechecks_before_delete(self):
        # 模擬發布後回收前斷電，再破壞成員；重新讀回不成功時兩個原檔必須保留。
        self.start(self.root)
        a = ready(self.root,'A',[old.event(number=1)],DAY)
        b = ready(self.root,'B',[old.event(number=2)],DAY)
        with patch.object(merge,'clean_workers',side_effect=OSError('simulated stop')):
            with self.assertRaisesRegex(OSError,'simulated stop'):
                merge.merge_once(self.root)
        arc = next((self.root/'archive').rglob('*.gz'))
        good = arc.read_bytes()
        arc.write_bytes(good[:-8])
        with self.assertRaises(OSError):
            merge.merge_once(self.root)
        self.assertTrue(a.exists() and b.exists())
        arc.write_bytes(good)
        self.assertEqual(merge.merge_once(self.root)['cleaned'],2)
        self.assertEqual([r['seq'] for r in old.read_records(self.root)],[1,2])

    def test_late_duplicate_revalidates_referenced_archive(self):
        # 遲到副本可能完全沒有新正式序號，原事件所在的分卷仍必須可讀。
        self.start(self.root)
        trade = old.event(number=1)
        ready(self.root,'A',[trade],DAY)
        ready(self.root,'B',[],DAY)
        self.assertEqual(merge.merge_once(self.root)['verified_through_seq'],1)
        late = ready(self.root,'B',[trade],DAY+60)
        path = next((self.root/'archive').rglob('*.gz'))
        good = path.read_bytes()
        path.write_bytes(good[:-3])
        with self.assertRaises(OSError):
            merge.merge_once(self.root)
        self.assertTrue(late.is_file())
        path.write_bytes(good)
        self.assertEqual(merge.merge_once(self.root)['cleaned'],1)

    def test_dates_rollover_mixed_layout_and_missing_channel(self):
        # 價格事件的接收日期可倒退；新舊封段共存及頻道缺檔均依原始序號定位。
        config = old.config()
        root = self.root
        rows = [old.event(channel=ch,number=i,local=(DAY+d)*10**6) for i,(ch,d) in enumerate(
                [('trade',1),('ticker',1),('trade',-1),('trade',2),('trade',3)],1)]
        with closing(old.MergeStore(root,config)) as store:
            old.send(store,'a',rows[:2])
            store.seal()
            old.send(store,'a',rows[2:],start=3)
        old.atomic_json(root/'manifest.json',dict(schema_version=3,run_id='fixed',status='stopped',
                        started_us=1,ended_us=(DAY+3)*10**6,raw_records=5,config=config))
        with closing(sqlite3.connect(root/'_state/merge.sqlite')) as db, db:
            db.execute('UPDATE sealed_at SET closed=0')
        archive.archive_run(root,limit=1,part_bytes=1)
        self.assertEqual([r['seq'] for r in old.read_records(root)],list(range(1,6)))
        archive.archive_run(root,part_bytes=1)
        self.assertTrue(list((root/'archive/2023-12-31').rglob('*_trade_*.gz')))
        self.assertTrue(list((root/'archive/2024-01-01').rglob('*p002.jsonl.gz')))
        names = list(archive_sources(root))
        raw = []
        for name,first,last in names:
            with open_sealed(root,name) as stream:
                raw.extend(json.loads(line)['seq'] for line in stream)
        self.assertEqual(raw,list(range(1,6)))
        next((root/'archive').rglob('*_ticker_*.gz')).unlink()
        report = norm.replay(norm.mapper_for('binance'),root,root/'normalized')
        warnings = report['recovery_warnings']
        self.assertTrue(any('ticker' in w.get('archive_path','') for w in warnings))
        self.assertTrue(any((w.get('first_seq'),w.get('last_seq')) == (2,2) for w in warnings))
        self.assertEqual(report['raw_records'],4)

    def test_real_spool_recovery_and_live_day_frontier(self):
        # 以實際 spool 及未完成的發布測試重啟，兩條合併邊界都越過午夜才開放前日。
        options = self.start(self.root)['redundancy']
        path = self.root/'workers/A'
        path.mkdir(parents=True)
        spool = Spool(self.root/'_spool/A',options)
        spool.emit(old.event(local=(DAY-1)*10**6))
        spool.close()
        try:
            with patch.object(spool,'acknowledge',side_effect=OSError('crash')):
                with self.assertRaises(OSError):
                    sealer.seal_worker(spool,path,'A',1,DAY)
            self.assertEqual(spool.ack,0)
            sealer.seal_worker(spool,path,'A',1,DAY,True)
            self.assertEqual(spool.ack,1)
        finally:
            spool.close_database()
        ready(self.root,'B',[],DAY)
        merge.merge_once(self.root)
        with self.assertRaisesRegex(ValueError,'unmerged worker'):
            sealed_snapshot(self.root,'2023-12-31',True)
        receipt = next(path.glob('*.ready'))
        info = json.loads(receipt.read_bytes())
        old.atomic_json(receipt, dict(info,closed=time.time()-301))
        merge.merge_once(self.root)
        self.assertEqual(sealed_snapshot(self.root,'2023-12-31',True),1)

    def test_cold_confirmation_failure_keeps_both_worker_inputs(self):
        # 副盤校驗完成後熱盤提交中斷，重試須認回同一批成員才可回收原件。
        self.start(self.root)
        a = ready(self.root,'A',[old.event(number=1)],DAY)
        b = ready(self.root,'B',[old.event(number=2)],DAY)
        remote = self.root/'cold-test'
        old.atomic_json(self.root/'_state/cold.json',{'volume_id':'fixture'})
        record_source = archive.record_source
        def interrupt_primary(db, *args):
            # 副盤先前成功寫入的來源收據必須能在重試後沿用。
            if Path(db.execute('PRAGMA database_list').fetchone()[2]).is_relative_to(remote):
                return record_source(db,*args)
            raise OSError('injected primary commit failure')
        with patch.object(archive,'volume',return_value=remote):
            with patch.object(archive,'record_source',side_effect=interrupt_primary):
                with self.assertRaisesRegex(OSError,'primary commit'):
                    merge.merge_once(self.root)
            self.assertTrue(a.exists() and b.exists())
            self.assertEqual(merge.merge_once(self.root,finalize=True)['cleaned'],2)
        self.assertEqual(list(old.read_records(remote)),list(old.read_records(self.root)))
        self.assertEqual(json.loads((remote/'manifest.json').read_bytes())['status'],'stopped')
        local = next((self.root/'archive').rglob('*.jsonl.gz'))
        local.unlink()
        with patch('common.segments.volume',return_value=remote):
            report = norm.replay(norm.mapper_for('binance'),self.root,self.root/'normalized')
        self.assertEqual(report['raw_records'],2)
        self.assertTrue(any(w['reason']=='recovered_from_cold' for w in report['recovery_warnings']))
        self.assertFalse(any(w['reason']=='sequence gap' for w in report['recovery_warnings']))


class CaptureCommandTests(unittest.IsolatedAsyncioTestCase):
    async def test_two_cli_processes_seal_merge_and_finalize(self):
        # 真實子程序共用本機行情伺服器及同一批次，走正式 CLI 與關機封段流程。
        fixture = old.RuntimeTests()
        server, port = await fixture.start_fixture()
        self.addAsyncCleanup(server.cleanup)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)/'run'
            stage = Path(__file__).resolve().parents[1]/'01_collector'
            script = str(stage/'01_collect.py')
            config = json.loads((stage/'settings.json').read_bytes())
            config['exchanges'] = {'binance':dict(markets={'binance-futures':dict(symbols=['BTCUSDT'],channels=['trade'])})}
            config['futures_ws']['trade'] = [f'ws://127.0.0.1:{port}/binance-futures']
            config.setdefault('redundancy',{}).update(segment_seconds=1,heartbeat_seconds=.2,min_free_gib=.001)
            path = Path(directory)/'settings.json'
            old.atomic_json(path,config)
            async def run(*args):
                # 擷取命令的退出碼與錯誤內容，逾時會回收子程序。
                p = await asyncio.create_subprocess_exec(sys.executable,script,*map(str,args),
                            stdout=asyncio.subprocess.PIPE,stderr=asyncio.subprocess.STDOUT)
                try:
                    output, _ = await asyncio.wait_for(p.communicate(),30)
                    self.assertEqual(p.returncode,0,output.decode()[-2500:])
                finally:
                    if p.returncode is None:
                        p.kill()
                        await p.wait()
            await asyncio.gather(*(run('capture','--output',root,'--slot',slot,'--exchange','binance',
                                       '--config',path,'--duration','2') for slot in ('A','B')))
            self.assertGreaterEqual(fixture.connections,2)
            await run('merge-once','--input',root)
            for folder in (root/'workers/A',root/'workers/B'):
                markers = list(folder.glob('*.ready'))
                self.assertTrue(markers)
                for mark in markers:
                    value = json.loads(mark.read_bytes())
                    old.atomic_json(mark,dict(value,closed=time.time()-301))
            await run('merge-once','--input',root,'--finalize')
            records = list(old.read_records(root))
            self.assertGreater(len(records),0)
            self.assertEqual([r['seq'] for r in records],list(range(1,len(records)+1)))
            self.assertFalse(list((root/'workers').rglob('*.jsonl')))
