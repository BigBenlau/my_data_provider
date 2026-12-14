"""跨批合併、交接及持續重播的磁碟驗收。"""
import asyncio
from contextlib import closing
import csv
import gzip
import shutil
from importlib import import_module
import json
from pathlib import Path
import sqlite3
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

from test_channel_archive import DAY, MARKETS, Spool, archive, capture, merge, native, norm, old, ready, sealer
from test_pipeline_boundaries import MID, book
from test_batch_rotation import read, publish, rotation, engine
from common.channel_archive import read_catalog, archive_db
from common.legacy_archive import continuous_segment

cohorts = import_module('01_collector.storage.segments.cohorts')
previous = import_module('01_collector.storage.segments.predecessor')
GroupLines = import_module('01_collector.runtime.network.ws_rotation').GroupLines


def trade(n, offset=0, market='binance-futures', **changes):
    # 刻意保留不同發布時間與接收時間，方便逐欄檢查歸檔及 Tardis 日期。
    record = old.event(number=n,local=MID+offset,market=market)
    payload = json.loads(record['raw'])
    payload['data'].update(T=MID//1000+n,E=MID//1000+n)
    payload['data'].update(changes)
    return dict(record,raw=json.dumps(payload))


def seal(root, slot, rows, boundary=DAY+60, *, first=1, stopped=False, age=305):
    # 每份封段附有與生產環境相同的批次身分，可各自前進或停在緩衝期。
    path = ready(root,slot,rows,boundary,age,first)
    mark = path.parent/'sealed.json'
    meta = read(root/'manifest.json')
    batch = {'cohort_id':meta['cohort_id']} if meta.get('cohort_id') else {}
    publish(mark,dict(read(mark),run_id=meta['run_id'],stopped=stopped,**batch))
    entry = path.with_suffix('.ready')
    if entry.exists():
        publish(entry,dict(read(entry),**batch))
    return path


def records(root):
    # 只讀固定入口已核准的收據，亦還原首次換版時指向舊日檔的原文。
    m = read(root/'manifest.json')
    high = read(root/'_state/verified.json')['seq']
    with read_catalog(archive_db(root),m['run_id']) as db:
        for name,*receipt in db.execute('SELECT name,first,last,digest FROM sources WHERE last<=? ORDER BY first',(high,)):
            with continuous_segment(root,m,name,tuple(receipt)) as stream:
                for row in stream:
                    yield row if isinstance(row,dict) else json.loads(row)


def container(project, service, path, *command):
    # Compose 實際掛載與完整命令使用同一套角色驗證。
    return dict(Id=project+'-'+service,Image='image',Args=[engine.ENTRY,*command],
                Config=dict(User='',Labels={'com.docker.compose.project':project,'com.docker.compose.service':service}),
                State=dict(Running=True,Health=dict(Status='healthy')),Mounts=[dict(Type='bind',Destination='/data',Source=str(path))])


class ContinuousTests(unittest.TestCase):
    def setUp(self):
        # 只在臨時目錄操作完整的實體封段、SQLite 及壓縮檔。
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name).resolve()
        self.root = self.base/'merged/binance'

    def attach(self, name, family='binance'):
        # 每一批都有不同的 run_id，正式歸檔固定共用。
        self.root = self.base/'merged'/family
        folder = self.base/name/family
        folder.parent.mkdir()
        cohorts.attach(folder,self.root,old.config(family))
        return folder

    def test_four_lanes_conflict_and_duplicate_only_receipt(self):
        # 新批全是副本也必須有已驗證的交付證據，跨市場與不同 X 保留。
        a,b = self.attach('one'),self.attach('two')
        first = trade(7,1,X='MARKET')
        variant = trade(7,2,X='MARKET',E=123)
        spot = trade(7,3,market='binance')
        seal(a,'A',[first,spot,trade(8,9)])
        seal(a,'B',[variant,trade(7,4,market='binance',E=234),trade(7,5,X='INSURANCE_FUND')])
        seal(b,'A',[variant])
        seal(b,'B',[variant])
        with self.assertLogs('market-data','WARNING') as logs:
            report = merge.merge_once(self.root)
        self.assertEqual(len(logs.records),1)
        self.assertIn('data.X',logs.output[0])
        self.assertEqual((report['cleaned'],report['verified_through_seq']),(4,4))
        self.assertEqual(cohorts.delivered(self.root,read(b/'manifest.json'),4),[])
        rows = list(records(self.root))
        self.assertEqual([r['seq'] for r in rows],[1,2,3,4])
        self.assertEqual(rows[0]['raw'],first['raw'])
        self.assertEqual(rows[0]['source_run_id'],read(a/'manifest.json')['run_id'])
        self.assertEqual((rows[0]['source_slot'],rows[0]['source_session'],rows[0]['local_timestamp']),('A','s',MID+1))
        self.assertTrue(rows[2]['content_conflict'])
        self.assertEqual(rows[1]['exchange'],'binance')
        with closing(sqlite3.connect(self.root/'_state/merge.sqlite')) as db:
            self.assertEqual(db.execute('SELECT sum(duplicates) FROM source_counts').fetchone(),(4,))
            self.assertEqual(db.execute('SELECT seq,variant_seq FROM conflicts').fetchall(),[(1,3)])
            self.assertEqual(db.execute('SELECT fields FROM conflict_fields').fetchall(),[('["data.X"]',)])
        self.assertFalse(list(self.root.rglob('*.ready')))

    def test_binance_time_only_round_trip_and_live_limit(self):
        # 僅 E 改動時兩市場各留一筆，未成熟的新段不進入 02。
        run = self.attach('one')
        markets = ('binance','binance-futures')
        seal(run,'A',[trade(3,3,m) for m in markets])
        seal(run,'B',[trade(3,4,m,E=55) for m in markets])
        self.assertEqual(merge.merge_once(self.root)['verified_through_seq'],2)
        pending = seal(run,'B',[trade(4,61_000_000)],DAY+120,first=3,age=1)
        merge.merge_once(self.root)
        report = norm.replay(norm.mapper_for('binance'),self.root,self.base/'csv')
        self.assertTrue(pending.exists())
        self.assertEqual(report['raw_records'],2)
        self.assertEqual(sum(report['rows'].values()),2)
        self.assertEqual(report['inputs'][0]['sealed_through_seq'],2)
        for path in (self.base/'csv').glob('*/trades/*.csv'):
            with path.open() as f:
                row, = csv.DictReader(f)
                self.assertEqual((int(row['timestamp']),int(row['local_timestamp'])),(MID+3000,MID+3))
        with self.assertRaisesRegex(ValueError,'margin'):
            norm.replay(norm.mapper_for('binance'),self.root,self.base/'future',end=MID)
        with self.assertRaisesRegex(ValueError,'cohort'):
            norm.replay(norm.mapper_for('binance'),run,self.base/'wrong')

    def test_utc_midnight_and_cross_batch_quote(self):
        # 收在午夜前的快照按事件日出 CSV，換批後只有增量，仍能延續一檔。
        a = self.attach('old','bybit')
        seal(a,'A',[book(1,-1,True)],DAY)
        seal(a,'B',[],DAY)
        merge.merge_once(self.root)
        b = self.attach('new','bybit')
        seal(a,'A',[],DAY+180,first=2)
        seal(a,'B',[],DAY+180)
        seal(b,'A',[dict(book(2,5,False),session='replacement')],DAY+180)
        seal(b,'B',[book(2,6,False)],DAY+180)
        self.assertEqual(merge.merge_once(self.root)['verified_through_seq'],2)
        self.assertEqual(sorted(p.name for p in (self.root/'archive').glob('*.gz')),
                         ['2023-12-31.jsonl.gz','2024-01-01.jsonl.gz'])
        out = self.base/'csv'
        report = norm.replay(norm.mapper_for('bybit'),self.root,out,start=MID,end=MID+10_000_000,batch_size=1)
        with (out/'bybit/quotes/2024-01-01_BTCUSDT.csv').open() as f:
            self.assertEqual([r['bid_amount'] for r in csv.DictReader(f)],['1','2'])
        self.assertEqual(report['recovery_warnings'],[])
        self.assertEqual(len({r['source_run_id'] for r in records(self.root)}),2)

    def test_duplicate_only_rechecks_corrupted_archive(self):
        # 全副本段仍須重讀舊歸檔摘要，修復後按原游標重試，不會另配正式序號。
        a = self.attach('old')
        seal(a,'A',[trade(1)])
        seal(a,'B',[])
        merge.merge_once(self.root)
        b = self.attach('new')
        paths = [seal(b,slot,[trade(1,5,E=123)]) for slot in 'AB']
        path = next((self.root/'archive').glob('*.gz'))
        data = path.read_bytes()
        path.write_bytes(data[:-1])
        with self.assertRaises((OSError,EOFError)):
            merge.merge_once(self.root)
        self.assertTrue(all(p.exists() for p in paths))
        self.assertEqual(len(cohorts.delivered(self.root,read(b/'manifest.json'),1)),2)
        path.write_bytes(data)
        self.assertEqual(merge.merge_once(self.root)['cleaned'],2)
        self.assertEqual(len(list(records(self.root))),1)
        self.assertFalse(any(p.exists() for p in paths))

    def test_continuous_window_and_progress(self):
        # 以多個連續分鐘的獨立成交驗收回收，正常來源只留下最近摘要及逐席彙總。
        a = self.attach('old')
        count = 40
        metrics = []
        for minute in range(16):
            offset = minute*60_000_000
            rows = [trade(minute*count+i,offset+i,T=(MID+offset)//1000+i) for i in range(count)]
            for slot in 'AB':
                seal(a,slot,rows,DAY+60*(minute+1),first=1+minute*count)
            result = merge.merge_once(self.root)
            metrics.append(result['index_maintenance'])
        self.assertEqual(metrics[-1]['active_keys'],count*10)
        self.assertEqual(metrics[-1]['removed'],count)
        self.assertEqual((result['pending_segments'],result['pending_inputs']),(0,0))
        self.assertGreater(result['peak_rss_bytes'],0)
        self.assertIn('reusable_pages',metrics[-1])
        with closing(sqlite3.connect(self.root/'_state/merge.sqlite')) as db:
            for table in ('observations','capture_segments','segments','outbox','sealed_at'):
                self.assertEqual(db.execute(f'SELECT count(*) FROM {table}').fetchone(),(0,))
        self.assertFalse((self.root/'_state/index_archive.sqlite').exists())
        self.assertEqual(len(list(records(self.root))),16*count)

    def test_initial_upgrade_prefix_overlap_and_legacy_identity(self):
        # 升級前的完整段沿用舊序號。交接時新側先到也引用舊原文，舊方獨有與新方獨有都可重播。
        legacy = self.base/'server/binance'
        cfg = old.config()
        capture.initialize_run(legacy,cfg)
        old.Schedule(legacy/'_state/schedule.sqlite',cfg).close()
        seal(legacy,'A',[trade(1,-70000000)],DAY-60)
        seal(legacy,'B',[],DAY-60)
        merge.merge_once(legacy)
        new = self.attach('new')
        previous.register(self.root,legacy)
        self.assertEqual(cohorts.schedule_path(new),legacy/'_state/schedule.sqlite')
        seal(legacy,'A',[trade(2,10),trade(3,12)],first=2,stopped=True)
        seal(legacy,'B',[],stopped=True)
        merge.merge_once(legacy)
        saved = {p:p.read_bytes() for p in (legacy/'archive').glob('*.gz')}
        seal(new,'A',[trade(2,5,E=55),trade(4,14)])
        seal(new,'B',[trade(2,6),trade(3,13)])
        # 第一代已無待合併段，仍須明確結案，否則新側超過 legacy 水位的獨有成交會一直等待。
        blocked = merge.merge_once(self.root)
        self.assertIn('legacy',blocked['blocked_by_frontier_us'])
        self.assertFalse((self.root/'_state/predecessor-complete.json').exists())
        merge.merge_once(legacy,finalize=True)
        report = merge.merge_once(self.root)
        self.assertFalse(report.get('blocked_by_frontier_us'))
        self.assertEqual(report['verified_through_seq'],4)
        restored = list(records(self.root))
        self.assertEqual([json.loads(row['raw'])['data']['t'] for row in restored],[1,2,3,4])
        self.assertEqual((restored[1]['raw'],restored[1]['local_timestamp']),(trade(2,5,E=55)['raw'],MID+5))
        self.assertTrue(all(p.read_bytes()==v for p,v in saved.items()))
        lines = [json.loads(line) for p in (self.root/'archive').glob('*.gz') for line in gzip.open(p)]
        self.assertEqual([r['archive_ref'][-1] for r in lines if 'archive_ref' in r],[2,3])
        self.assertEqual([r['seq'] for r in lines if 'raw' in r],[4])
        self.assertEqual(read(self.root/'_state/predecessor-complete.json')['last'],3)
        proof = norm.replay(norm.mapper_for('binance'),self.root,self.base/'csv')
        self.assertEqual(sum(proof['rows'].values()),4)
        publish(legacy/'manifest.json',dict(read(legacy/'manifest.json'),run_id='wrong'))
        with self.assertRaisesRegex(ValueError,'identity'):
            norm.replay(norm.mapper_for('binance'),self.root,self.base/'bad')

    def test_two_projects_need_both_new_worker_receipts(self):
        # Docker 均健康及舊序號已驗證，仍不能跳過兩席新批次的持久收據。
        cfg = rotation.group_config('bybit',settings=dict(tokens=['BTC'],markets={'bybit':['publicTrade']}))
        self.root = self.base/'merged/bybit'
        now = time.time()
        row = native('bybit','bybit','publicTrade','BTCUSDT',1,int((now-2)*1e6))
        payload = json.loads(row['raw'])
        payload['data'][0]['T'] = int((now-2)*1000)
        row['raw'] = json.dumps(payload)
        for batch in ('old','new'):
            folder = self.base/batch/'bybit'
            folder.parent.mkdir()
            cohorts.attach(folder,self.root,cfg)
            for slot in 'AB':
                seal(folder,slot,[row],now)
            if batch=='old':
                merge.merge_once(self.root)
        publish(folder.parent/'release.json',dict(merged=str(self.root.parent),merger_project='stable'))
        m = read(folder/'manifest.json')
        samples = {}
        inventory = []
        for slot in 'AB':
            name = 'bybit/BTCUSDT/publicTrade'
            feed = dict(connected=True,subscribed=True,session=slot,last_data_us=int((now-1)*1e6),last_delivery=1)
            state = dict(worker=slot,identity=m['identity'],cohort_id=m.get('cohort_id'),started=now-100,updated=now-1,written=1,feeds={name:feed})
            samples[slot] = rotation.snapshot(state,{},now-1,cfg['redundancy'])
            feed['last_delivery'] = state['written'] = 2
            publish(folder/'workers'/slot/'health.json',state)
            inventory.append(container('new','bybit-'+slot.lower(),folder.resolve(),'capture','--exchange','bybit',
                                       '--output','/data','--slot',slot))
        publish(folder/'_state/ws-health.json',dict(samples=samples,checked=now-1))
        inventory.append(container('stable','bybit',self.root,'merge-once','--input','/data','--follow'))
        job = dict(project='new',image='image')
        record = dict(expected=m['identity'],old_id='old')
        with patch.object(engine,'containers',return_value=inventory):
            self.assertEqual(len(rotation.readiness(folder.parent,'bybit',job,record)),2)
            self.assertEqual(merge.merge_once(self.root)['verified_through_seq'],1)
            self.assertEqual(rotation.readiness(folder.parent,'bybit',job,record),[])
            roles = engine.register(folder.parent,['bybit'])['bybit']
            self.assertEqual([roles[k]['project'] for k in ('A','B','merge')],['new','new','stable'])

    def test_retirement_after_verified_spools(self):
        # 確認接手之前不停止舊席，驗證後移除舊 A/B 及其 spool，保留固定合併器。
        a,b = self.attach('one'),self.attach('two')
        for slot in 'AB':
            folder = a/'workers'/slot
            folder.mkdir(parents=True)
            spool = Spool(a/'_spool'/slot,old.config()['redundancy'])
            spool.emit(trade(1))
            spool.close()
            sealer.seal_worker(spool,folder,slot,1,DAY+60,True,run_id=read(a/'manifest.json')['run_id'])
            spool.close_database()
            path = next(folder.glob('*.ready'))
            publish(path,dict(read(path),closed=time.time()-350))
            seal(b,slot,[trade(1,50)])
        roles = {name:dict(id=name,project='old') for name in ('A','B','merge')}
        item = dict(old_id=read(a/'manifest.json')['run_id'],roles=roles,phase='overlap')
        job = dict(old=str(a.parent),new=str(b.parent))
        with (patch.object(engine,'containers',return_value=[]),patch.object(engine,'stop') as stop,
              patch.object(engine,'remove_stopped') as removed,patch.object(rotation,'readiness',side_effect=[['waiting'],[]])):
            self.assertEqual(rotation.advance(job,'binance',item),['waiting'])
            stop.assert_not_called()
            rotation.advance(job,'binance',item)
            stop.assert_called_once_with([roles['A'],roles['B']])
            item['after'] = 0
            self.assertIn('awaiting',rotation.advance(job,'binance',item)[0])
            removed.assert_not_called()
            merge.merge_once(self.root)
            rotation.advance(job,'binance',item)
            removed.assert_called_once_with({'A':roles['A'],'B':roles['B']})
        self.assertEqual(item['phase'],'complete')
        self.assertFalse(list((a/'_spool').rglob('*.sqlite')))
        self.assertEqual(cohorts.retire(a)['status'],'complete')
        self.assertEqual(list(read(self.root/'_state/cohorts.json').values()),['two'])

    def test_all_exchanges_can_replay_portable_catalog(self):
        # 備份只含 manifest 和 archive，五家都能還原歸檔，不依賴工作庫或 worker。
        for family,market,channel,symbol in MARKETS:
            with self.subTest(family=family):
                a = self.attach(family,family)
                record = trade(5,5) if family=='binance' else native(family,market,channel,symbol,5,MID+5)
                for slot in 'AB':
                    seal(a,slot,[record])
                self.assertEqual(merge.merge_once(self.root)['verified_through_seq'],1)
                target = self.base/'copy'/family
                shutil.copytree(self.root/'archive',target/'archive')
                shutil.copy2(self.root/'manifest.json',target/'manifest.json')
                self.assertEqual(len(list(old.read_records(target))),1)
                report = norm.replay(norm.mapper_for(family),target,self.base/'csv'/family)
                self.assertEqual(sum(report['rows'].values()),1)
                self.assertFalse(report['recovery_warnings'])

    def test_rest_weak_identity_and_late_trade(self):
        # REST 只有同一請求可合併，弱身分即使原文相同仍保留。歷史成交保留並警示。
        root = self.attach('poll')
        response = dict(trade(1),kind='rest',channel='openInterest',request_id='same',
                        raw=json.dumps(dict(symbol='BTCUSDT',openInterest='100',time=DAY*1000)))
        weak = old.event('ticker',local=MID+1)
        seal(root,'A',[response,weak,trade(9,2,T=1)])
        seal(root,'B',[response,weak,dict(response,request_id='another',local_timestamp=MID+3)])
        with self.assertLogs('market-data','WARNING') as logs:
            merge.merge_once(self.root)
        self.assertIn('late_trade',logs.output[0])
        self.assertIn('"trade_id":9',logs.output[0])
        data = list(records(self.root))
        self.assertEqual([r['request_id'] for r in data if r['kind']=='rest'],['same','another'])
        self.assertEqual(len([r for r in data if r.get('identity_unverified')]),2)
        self.assertEqual(len(data),5)

    def test_invalid_input_or_failed_publication_keeps_source_and_old_snapshot(self):
        # 持續合併器遇錯仍可從上一個已發布序號重播，修復後只提交尚未完成的正式段。
        a = self.attach('old')
        seal(a,'A',[trade(1)])
        seal(a,'B',[])
        merge.merge_once(self.root)
        second = seal(a,'A',[trade(2,61_000_000)],DAY+120,first=2)
        seal(a,'B',[],DAY+120)
        saved = second.read_bytes()
        second.write_bytes(saved.replace(b'100.000001',b'100.000002'))
        with self.assertRaisesRegex(ValueError,'SHA-256'):
            merge.merge_once(self.root)
        self.assertTrue(second.exists())
        second.write_bytes(saved)
        with patch.object(archive,'verify',side_effect=OSError('verification failed')):
            with self.assertRaisesRegex(OSError,'verification failed'):
                merge.merge_once(self.root)
        self.assertTrue(second.exists())
        self.assertEqual([row['seq'] for row in old.read_records(self.root)],[1])
        with self.assertRaisesRegex(ValueError,'persistent merger'):
            merge.merge_once(a)
        self.assertEqual(merge.merge_once(self.root)['verified_through_seq'],2)
        self.assertFalse(second.exists())
        self.assertEqual([row['seq'] for row in old.read_records(self.root)],[1,2])

    def test_sparse_candidate_needs_heartbeat(self):
        # 清算不等真實爆倉，訂閱及心跳缺一不可，逾時則只撤掉候選。
        cfg = old.config()
        groups = old.feed_groups(cfg)
        worker = SimpleNamespace(config=cfg,groups=groups,worker_id='A',event=Mock(),spool=SimpleNamespace(written=1),options=cfg['redundancy'])
        group = next(g for g in groups if g['feeds'][0]['channel']=='forceOrder')
        line = GroupLines(worker,group)
        state = {f'{f["exchange"]}/{f["symbol"]}/{f["channel"]}':
                 dict(connected=True,subscribed=True,session='new') for f in group['feeds']}
        line.opened,line.reason = 980,'expiry'
        line.active,line.candidate,line.scheduled_until = (state,'old'),(state,'new'),1100
        self.assertFalse(line.ready(1000))
        for v in state.values():
            v['last_control_us'] = 999_000_000
        self.assertTrue(line.ready(1000))
        line.close = AsyncMock()
        asyncio.run(line.refresh(1101))
        line.close.assert_awaited_once_with((state,'new'))
        self.assertEqual(line.active,(state,'old'))
        self.assertIsNone(line.candidate)

    def test_refresh_stagger_and_durable_promotion(self):
        # 同一群組兩席錯開，持久游標未達首筆前候選不可取代現役。
        cfg = old.config()
        groups = old.feed_groups(cfg)
        worker = SimpleNamespace(config=cfg,groups=groups,worker_id='A',spool=SimpleNamespace(written=1),stats={},event=Mock())
        offsets = set()
        for slot in 'AB':
            worker.worker_id = slot
            for group in groups:
                line = GroupLines(worker,group)
                t = line.next_refresh(1000)
                self.assertGreaterEqual(t-1000,23*3600+40*60)
                self.assertLessEqual(t-1000,23*3600+50*60)
                offsets.add(round(t,4))
        self.assertEqual(len(offsets),2*len(groups))
        group = next(g for g in groups if g['feeds'][0]['channel']=='trade')
        line = GroupLines(worker,group)
        worker.options = cfg['redundancy']
        worker.schedule = SimpleNamespace(call=AsyncMock(return_value=True))
        state = {f'{f["exchange"]}/{f["symbol"]}/{f["channel"]}':
                 dict(first_delivery=2,last_data_us=1000000000,connected=True,subscribed=True,session='new',
                      probe=[[990+i,str(i),2,True] for i in range(3)]) for f in group['feeds']}
        line.opened,line.reason = 980,'expiry'
        line.active,line.candidate,line.scheduled_until = (state,'old'),(state,'new'),1100
        line.close = AsyncMock()
        asyncio.run(line.refresh(1000))
        line.close.assert_not_called()
        worker.spool.written = 2
        asyncio.run(line.refresh(1001))
        line.close.assert_awaited_once_with((state,'old'))
        self.assertEqual(line.active,(state,'new'))
