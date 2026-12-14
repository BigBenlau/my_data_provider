"""跨批交付身分、新快照接合及聯合深度監察。"""
import csv
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from review import reproduce as c
from test_continuous_archive import records


def trace(root, market, workers, during, first_gap=False, stale=False, bridge=False):
    # 兩次重建，第一個舊簿已錯過 110 到 125，中間缺口不可消失。
    spot = market=='binance'
    channel = 'depth@100ms' if spot else 'depth@0ms'
    archive = root/'merged/binance'
    cfg = c.old.group_config('binance',settings=dict(tokens=['BTC'],markets={market:[channel,'depthSnapshot']}))
    batch = c.attach(root,archive,'one',cfg)
    def snap(last,n):
        # 模擬權重排程器保存的請求起點與獨立回應世代。
        return dict(exchange=market,symbol=c.SYMBOL,channel='depthSnapshot',kind='rest',session='rest',
                    raw=json.dumps(dict(lastUpdateId=last,bids=[['99',str(last)]],asks=[['101','3']])),
                    time_unit='ms',request_id=str(n),generation=n,request_started_us=c.MID+n*1000-1500,
                    local_timestamp=c.MID+n*1000)
    def delta(prev,last,n):
        # 期貨與現貨採不同接合條件。
        row = c.delta(prev,last,n)
        payload = json.loads(row['raw'])
        payload['stream'] = 'btcusdt@'+channel
        if spot:
            payload['data'].pop('pu')
        return dict(row,channel=channel,exchange=market,raw=json.dumps(payload))
    rows = [snap(99 if spot else 100,2),delta(99,100,3),delta(100,110,4),delta(125,130,5),
            snap(140,7 if during else 6),delta(130,150,6 if during else 7),delta(150,170,8),
            snap(180,9),delta(170,190,10),delta(190,210,11)]
    if bridge:
        # 已暫存的第一條增量就是惟一能接通替代快照的邊。
        rows[4] = snap(128,6)
    if first_gap:
        del rows[1:3]
    if stale:
        extra = snap(125,7)
        extra.update(request_started_us=c.MID+6050,local_timestamp=c.MID+6400)
        rows.append(extra)
    rows.sort(key=lambda r:r['local_timestamp'])
    c.seal(batch,'A',rows)
    c.seal(batch,'B',[r for r in rows if r['kind']=='ws'])
    c.merge.merge_once(archive)
    report = c.norm.replay(c.norm.mapper_for('binance'),archive,root/'csv',binance_workers=workers)
    with next((root/'csv'/market/'quotes').glob('*.csv')).open() as stream:
        return [r['bid_amount'] for r in csv.DictReader(stream)], report


class RecoveryTests(unittest.TestCase):
    def test_multiple_snapshots(self):
        # 請求期間已收和快照後才收的增量，在單程序及多程序均須可接合。
        for market in ('binance','binance-futures'):
            for workers,during in ((1,False),(2,True)):
                with self.subTest(market=market,workers=workers), TemporaryDirectory() as folder:
                    amounts,report = trace(Path(folder),market,workers,during)
                    self.assertEqual(amounts,['100','110','150','170','190','210'])
                    self.assertTrue(report['warning_count'])

    def test_delayed_stale_snapshot_cannot_overwrite_candidate(self):
        # 更新的請求回傳較低序號時，仍應保有原候選並從可接的 150 取得報價。
        with TemporaryDirectory() as folder:
            rows,report = trace(Path(folder),'binance-futures',1,False,stale=True)
            self.assertEqual(rows,['100','110','150','170','190','210'])
            self.assertIn('stale_snapshot',str(report))

    def test_only_buffered_edge_must_leave_recovery_warning(self):
        # 原簿已同步及尚未同步兩種路徑都必須保留被快照跨過的缺口。
        for first in (True,False):
            with TemporaryDirectory() as folder:
                rows,report = trace(Path(folder),'binance-futures',1,False,first_gap=first,bridge=True)
                self.assertIn('130',rows)
                self.assertIn('depth restored from snapshot',str(report['recovery_warnings']))

    def test_unsynced_first_snapshot_recovery(self):
        # 首張快照尚未接通時發生缺口，後續有效快照也必須結案並留下原缺口範圍。
        with TemporaryDirectory() as folder:
            rows,report = trace(Path(folder),'binance-futures',1,False,first_gap=True)
            self.assertEqual(rows,['150','170','190','210'])
            self.assertIn('depth restored from snapshot',str(report['recovery_warnings']))
            self.assertNotIn('unresolved pending depth',str(report['recovery_warnings']))

    def test_unstarted_replacement_does_not_block_older_delivery(self):
        # 不曾啟動的空席位有明確空水位。若已有任一待處理原檔，絕不沿用此例外。
        from test_continuous_archive import rotation
        with TemporaryDirectory() as folder:
            root = Path(folder)
            archive = root/'merged/binance'
            old = c.attach(root,archive,'first',c.config())
            previous = c.read(old/'manifest.json')
            new = root/'second/binance'
            new.parent.mkdir()
            c.cohorts.attach(new,archive,c.config(),previous=previous)
            meta = c.read(new/'manifest.json')
            record = dict(phase='queued',expected=meta['identity'],old_cohort=previous['cohort_id'])
            job = dict(stagger=True,new=str(new.parent),families={'binance':record})
            for slot in 'AB':
                c.seal(old,slot,[c.trade(1)])
            self.assertTrue(c.merge.merge_once(archive)['waiting_for'])
            rotation.empty_frontiers(job)
            report = c.merge.merge_once(archive)
            self.assertEqual(report['verified_through_seq'],1)
            self.assertTrue(c.cohorts.delivered(archive,meta,1))
            mark = new/'workers/A/sealed.json'
            prior = c.read(mark)
            (mark.parent/'pending.json').touch()
            rotation.empty_frontiers(job)
            self.assertEqual(c.read(mark),prior)

    def test_cohort_scoped_deliveries(self):
        # 兩個批次共用程式版本，A、B 各從一開始，兩個批次的收據互不替代。
        with TemporaryDirectory() as folder:
            root = Path(folder)
            archive = root/'merged/binance'
            old = c.attach(root,archive,'first',c.config())
            previous = c.read(old/'manifest.json')
            new = root/'second/binance'
            new.parent.mkdir()
            c.cohorts.attach(new,archive,c.config(),previous=previous)
            meta = c.read(new/'manifest.json')
            self.assertEqual(previous['run_id'],meta['run_id'])
            self.assertNotEqual(previous['cohort_id'],meta['cohort_id'])
            for n,batch in enumerate((old,new),1):
                for slot in ('A','B'):
                    path = c.seal(batch,slot,[c.trade(n,n)])
                    mark = path.parent/'sealed.json'
                    c.publish(mark,dict(c.read(mark),cohort_id=c.read(batch/'manifest.json')['cohort_id']))
            receipt = path.with_suffix('.ready')
            correct = c.read(receipt)
            c.publish(receipt,dict(correct,cohort_id=previous['cohort_id']))
            with self.assertRaisesRegex(ValueError,'mismatched segment cohort'):
                c.merge.merge_once(archive)
            self.assertTrue(path.exists())
            c.publish(receipt,correct)
            report = c.merge.merge_once(archive)
            self.assertEqual(len(report['verified_inputs']),4)
            self.assertEqual([r['source_cohort_id'] for r in records(archive)],[previous['cohort_id'],meta['cohort_id']])
            self.assertEqual(len(c.cohorts.delivered(archive,dict(meta,cohort_id='unknown'),2)),2)

from importlib import import_module
from types import SimpleNamespace
from unittest.mock import Mock, patch
import time

watch = import_module('01_collector.runtime.network.depth_watch')
rest = import_module('01_collector.runtime.network.rest_schedule')
sparse = import_module('01_collector.runtime.network.sparse_trade')
quiet = import_module('01_collector.deploy.quiet_handover')
gate = import_module('01_collector.deploy.handover')


class MonitorTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        # 每個測試使用一個真實的共用配額庫和兩個有獨立落盤水位的觀察者。
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name)
        (self.path/'_state').mkdir()
        self.cfg = c.old.config()
        self.schedule = rest.Schedule(self.path/'schedule.sqlite',self.cfg)
        self.addCleanup(self.schedule.close)
        self.feed = dict(exchange='binance-futures',symbol='BTCUSDT',channel='depth@0ms')
        self.name = 'binance-futures/BTCUSDT/depth@0ms'
        self.now = time.time_ns()//1000
        self.a,self.b = self.seat('A'),self.seat('B')

    def seat(self,slot):
        # 疑似故障才要求交換證據，正常串流無需每筆讀庫。
        worker = SimpleNamespace(root=self.path,cohort_id='C',owner='C/'+slot,generation='one',
                worker_id=slot,spool=SimpleNamespace(written=10),event=Mock(),schedule=self.schedule,
                lines={'g':Mock()},stats={self.name:dict(session=slot)})
        return watch.DepthWatch(worker)

    def send(self,seat,prev,last,delivery):
        # 即時序號觀察不依賴任何價量或已重建的訂單簿。
        seat.observe(dict(id='g'),self.feed,dict(data=dict(U=prev+1,u=last,pu=prev)),
                     seat.worker.stats[self.name],self.now,delivery)

    async def test_single_break_requires_committed_peer_chain(self):
        # 對席只有較大序號或尚在排隊均不能視為補齊。
        self.send(self.a,90,100,1)
        self.send(self.a,110,120,2)
        self.send(self.b,100,110,1)
        self.send(self.b,110,120,2)
        self.b.worker.spool.written = 1
        await self.a.step()
        await self.b.step()
        self.assertFalse(self.b.answers)
        self.b.worker.spool.written = 2
        await self.b.step()
        await self.a.step()
        self.assertEqual(self.a.summary[self.name]['status'],'peer_covered')
        self.a.worker.lines['g'].suspect.assert_called_once_with('A',depth=True)
        self.assertEqual(self.schedule.telemetry()['snapshots'],{})

    async def test_common_gap_coalesces_and_checks_snapshot(self):
        # 同一缺口兩席都看到時，只有一個待領取工作；補快照必須能接已落盤的原生邊。
        for seat in (self.a,self.b):
            self.send(seat,90,100,1)
            self.send(seat,110,120,2)
            await seat.step()
        await self.a.step()
        self.assertEqual(self.a.summary[self.name]['status'],'unconfirmed')
        self.assertEqual(self.b.summary[self.name]['status'],'unconfirmed')
        name = 'binance-futures/BTCUSDT/depthSnapshot'
        self.assertEqual(self.schedule.db.execute('SELECT id FROM jobs WHERE due=0').fetchall(),[(name,)])
        job = dict(id=name,request_id='snap')
        self.schedule.snapshot_attempt(job,self.now)
        self.schedule.snapshot_result(job,self.now,120)
        self.a.snapshot('binance-futures','BTCUSDT',120,self.now,3)
        self.send(self.a,120,130,4)
        await self.a.step()
        receipts = self.schedule.telemetry()['snapshots']
        self.assertEqual(receipts[name]['joined'],1)
        for seat in (self.a,self.b):
            seat.update_recovery(receipts)
            self.assertEqual(seat.summary[self.name]['status'],'recovered')

    async def test_joint_gap_survives_later_single_breaks(self):
        # 新的單席補齊不得消除先前共同失效，尚在核對時再斷鏈也不可略過。
        for seat in (self.a,self.b):
            self.send(seat,90,100,1)
            self.send(seat,110,120,2)
            await seat.step()
        await self.a.step()
        for base,a,b in ((120,self.a,self.b),(140,self.b,self.a)):
            self.send(a,base+10,base+20,4)
            self.send(b,base,base+10,3)
            self.send(b,base+10,base+20,4)
            await a.step()
            await b.step()
            await a.step()
            self.assertNotIn(self.name,a.pending)
            self.assertEqual(a.summary[self.name]['status'],'unconfirmed')
        self.send(self.a,170,180,5)
        self.send(self.a,190,200,6)
        self.assertEqual(self.a.questions[self.name]['start'],160)
        self.assertEqual(self.a.questions[self.name]['end'],200)

    async def test_reset_self_loop_and_broken_okx(self):
        # 同號自環不算接合，合法維護重置保留，新快照還須實際後續進度。
        feed = dict(exchange='okex',symbol='BTC-USDT',channel='books')
        name = 'okex/BTC-USDT/books'
        state = self.a.worker.stats[name] = dict(session='okx')
        def emit(p,u,n):
            # 正常情況及故障後重訂都走相同原生處理。
            obj = dict(action='snapshot' if p<0 else 'update',data=[dict(seqId=u,prevSeqId=p)])
            self.a.observe(dict(id='g'),feed,obj,state,self.now-2000000,n)
        emit(-1,99,1)
        emit(99,99,2)
        self.assertFalse(state['depth_join'])
        emit(99,5,3)
        self.assertFalse(self.a.pending)
        emit(8,10,4)
        await self.a.step()
        emit(-1,20,5)
        self.a.update_recovery({})
        self.assertEqual(self.a.summary[name]['status'],'unconfirmed')
        emit(20,25,6)
        emit(25,27,7)
        self.a.worker.spool.written = 6
        self.assertEqual(state["depth_join"],6)
        self.a.update_recovery({})
        self.assertEqual(self.a.summary[name]['status'],'recovered')

    async def test_unavailable_peer_does_not_prevent_recovery(self):
        # 另一席的狀態損壞時仍須保留本席斷鏈、要求保護快照。
        self.a.other.write_text('[]')
        self.now -= 3000000
        self.send(self.a,90,100,1)
        self.send(self.a,110,120,2)
        await self.a.step()
        self.assertEqual(self.a.summary[self.name]['status'],'unconfirmed')
        self.assertEqual(self.schedule.db.execute('SELECT count(*) FROM jobs WHERE due=0').fetchone()[0],1)

    async def test_broken_candidate_during_permit(self):
        # Docker 取樣到授予退役許可期間斷鏈，不可把舊接合證據套到新斷點。
        line = import_module('01_collector.runtime.network.ws_rotation').GroupLines(self.a.worker,dict(id='g'))
        candidate = dict(connected=True,subscribed=True,session='new',probe_snapshot=1,probe_join=3)
        line.candidate = ({'okex/BTC-USDT/books':candidate},)
        old = line.active = ({},)
        async def permit(*args):
            # 等候許可時已收到不連續的一筆。
            candidate['chain_ok'] = False
            return True
        with patch.object(self.schedule,'call',permit):
            self.assertFalse(await line.promote())
        self.assertIs(line.active,old)

    def test_restart_retries_orphan_snapshot(self):
        # 快照已寫入、序號驗證者退出，另一席重開同庫後須在沒有有效租約時補派。
        name = 'binance-futures/BTCUSDT/depthSnapshot'
        job = dict(id=name,request_id='before-stop')
        self.schedule.snapshot_attempt(job,self.now)
        self.schedule.snapshot_result(job,self.now,120)
        with self.schedule.db:
            self.schedule.db.execute('UPDATE jobs SET due=NULL,lease=0 WHERE id=?',(name,))
        other = rest.Schedule(self.path/'schedule.sqlite',self.cfg)
        self.addCleanup(other.close)
        now = other.now()
        self.assertNotIn(name,[row[0] for row in other.ready_jobs(now+2)])
        self.assertIn(name,[row[0] for row in other.ready_jobs(now+25)])
        self.assertEqual(other.db.execute('SELECT priority FROM jobs WHERE id=?',(name,)).fetchone(),(1,))
        # 舊版本消耗了一次重派但不會提交接合證據，冷卻後仍須可由新席重新領取。
        with other.db:
            other.db.execute('UPDATE jobs SET due=NULL WHERE id=?',(name,))
            other.db.execute('UPDATE snapshot_health SET joined=0 WHERE id=?',(name,))
            other.db.execute('INSERT OR REPLACE INTO progress VALUES(?,?)',(name,now+25))
        self.assertNotIn(name,[row[0] for row in other.ready_jobs(now+31)])
        self.assertIn(name,[row[0] for row in other.ready_jobs(now+50)])

    def test_snapshot_times_and_diagnostic_lease(self):
        # 失敗回應不應掩蓋上一次已落盤時間；診斷配額不會被活躍的另一席重置。
        job = dict(id='binance/BTCUSDT/depthSnapshot',request_id='s')
        for n in range(3):
            job.update(request_id=str(n))
            self.schedule.snapshot_attempt(job,self.now+n)
            self.schedule.snapshot_result(job,self.now+n,100+n,'bad' if n==2 else None)
        info = self.schedule.telemetry()['snapshots'][job['id']]
        self.assertGreater(info['last_success'],info['first_success'])
        self.assertEqual((info['last_update_id'],info['error']),(101,'bad'))
        token = self.schedule.diagnostic('binance')
        self.assertTrue(token)
        self.assertFalse(self.schedule.diagnostic('binance'))
        self.schedule.diagnostic_feedback('binance',60,{},token)
        self.assertFalse(self.schedule.diagnostic('binance'))
        self.assertEqual(self.schedule.active_requests(self.schedule.now()),0)


class QuietTradeTests(unittest.TestCase):
    def test_both_epochs_and_both_seats(self):
        # 四席持續有效，只有頭尾都無新增的獨立查證可以取代首筆稀疏成交。
        name = 'okex/GRT-USDT/trades-all'
        def states():
            # 建立同一連線正常但尚無 GRT 成交的心跳。
            return {s:dict(started=800,updated=999,written=12,feeds={
                name:dict(session=s,connected=True,subscribed=True,last_control_us=999000000)}) for s in 'AB'}
        new,old = states(),states()
        ident = quiet.identity(name,new,old,1000,10)
        self.assertEqual(len(ident),4)
        with patch.object(quiet,'latest',return_value=dict(time_ms=100000,id='1')) as latest:
            old['A']['feeds'][name]['last_data_us'] = 900000000
            conflict = quiet.identity(name,new,old,1000,10)
            self.assertFalse(quiet.verify(None,'okex',conflict,{},1000,800))
            with patch.object(quiet.time,'time',return_value=1000):
                first = quiet.verify(None,'okex',ident,{},1000,800)
            self.assertNotIn('confirmed_at',quiet.verify(None,'okex',ident,first,1599,800))
            valid = quiet.verify(None,'okex',ident,first,1601,800)
            self.assertEqual(valid['first'],valid['last'])
            latest.return_value = dict(time_ms=1600000,id='2')
            self.assertFalse(quiet.verify(None,'okex',ident,first,1602,800))
            latest.side_effect = OSError('unavailable')
            with self.assertRaises(OSError):
                quiet.verify(None,'okex',ident,first,1603,800)
        old['A']['feeds'][name]['last_delivery'] = 1
        self.assertNotEqual(quiet.identity(name,new,old,1000,10),ident)
        new['B']['feeds'][name]['subscribed'] = False
        self.assertIsNone(quiet.identity(name,new,old,1000,10))

    def test_upbit_listing_and_rest_identity(self):
        # ticket 必須與查詢相符，其他市場、空清單或未知訊息不構成訂閱證明。
        raw = {}
        group = dict(list_ticket='token',stats={'upbit/KRW-GRT/trade':raw})
        reply = dict(ticket='other',result=[dict(type='trade',codes=['KRW-GRT'])])
        sparse.listed(group,reply)
        self.assertFalse(raw)
        sparse.listed(group,dict(reply,ticket='token'))
        self.assertTrue(raw['subscribed'])
        self.assertNotIn('last_delivery',raw)
        with self.assertRaises(ValueError):
            sparse.parse('okex',dict(code='0',data=[dict(instId='BTC-USDT')]))
        data = dict(retCode=0,result=dict(category='spot',list=[dict(symbol='GRTUSDT',execId=2,time=90000)]))
        self.assertEqual(sparse.parse('bybit-spot',data)['id'],'2')
        with self.assertRaises(ValueError):
            sparse.parse('bybit',data)
        result = sparse.parse('upbit',[dict(market='KRW-GRT',sequential_id=99,timestamp=45000)])
        self.assertEqual(result,dict(id='99',time_ms=45000))
