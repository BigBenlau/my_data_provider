"""多商品低耗連線、共享配額、健康修復與重播的整體回歸。"""
import asyncio
from contextlib import closing
from decimal import Decimal
from importlib import import_module
import json
from pathlib import Path
import sqlite3
import tempfile
import time
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, Mock
import aiohttp

import test_redundancy as f
from test_normalize_markets import coin, mapper_for

health = import_module('01_collector.ops.ws_health')
status = import_module('01_collector.ops.status')
upgrade = import_module('01_collector.deploy.upgrade')
handshake = import_module('01_collector.runtime.network.handshake')
worker = import_module('01_collector.runtime.worker')
Pulse = import_module('01_collector.runtime.heartbeat').Pulse
GroupLines = import_module('01_collector.runtime.network.ws_rotation').GroupLines
PendingBooks = import_module('02_normalize_tardis.books.pending').PendingBooks


class Heartbeats(IsolatedAsyncioTestCase):
    def fixture(self, family):
        # 使用真正收訊狀態，各測試只替換網路及持久游標。
        cfg = f.group_config(family)
        group = f.feed_groups(cfg)[0]
        group['stats'] = {worker.key(v):dict(session='s',subscribed=True,connected=True,last_delivery=1)
                          for v in group['feeds']}
        source = SimpleNamespace(config=cfg,groups=[group],spool=SimpleNamespace(written=1),stop=asyncio.Event(),
                                 check_subscription=Mock(),control=Mock(),worker_id='A',uncovered=set())
        link = GroupLines(source,group)
        source.lines = {group['id']:link}
        link.active = group['stats'],None
        return Pulse(source,group,'s'),link

    async def test_multisymbol_sessions_over_loopback(self):
        # 用本機 WebSocket 走正式訂閱、ACK、協議 Ping、商品路由及 spool，Upbit 另走二進位。
        from aiohttp import web
        from test_channel_archive import MARKETS
        app = web.Application()
        app.router.add_get('/{market}',self.native_session)
        runner = web.AppRunner(app)
        await runner.setup()
        self.addAsyncCleanup(runner.cleanup)
        site = web.TCPSite(runner,'127.0.0.1',0)
        await site.start()
        port = runner.addresses[0][1]
        async with aiohttp.ClientSession() as client:
            for family,market,channel,symbol in MARKETS:
                cfg = f.group_config(family)
                cfg['redundancy'].update(min_free_gib=.00001,flush_seconds=.01)
                self.group = next(g for g in f.feed_groups(cfg) if g['id'].startswith(f'{market}/{channel}/'))
                self.assertEqual(len(self.group['feeds']),4)
                with tempfile.TemporaryDirectory() as tmp:
                    seat = worker.Worker(tmp,cfg,'A')
                    try:
                        self.group['stats'] = {worker.key(v):seat.stats[worker.key(v)] for v in self.group['feeds']}
                        async with client.ws_connect(f'http://127.0.0.1:{port}/{market}',autoping=False) as ws:
                            with self.assertRaisesRegex(ConnectionError,'websocket_closed'):
                                await asyncio.wait_for(seat.receive(ws,self.group,'loopback','session'),3)
                    finally:
                        seat.spool.close()
                        rows = [r['record'] for r in f.pending(seat.spool) if r['record']['kind']=='ws']
                        seat.spool.close_database()
                        seat.schedule.close()
                    self.assertEqual([r['symbol'] for r in rows],[v['symbol'] for v in self.group['feeds']])
                    self.assertTrue(all(r['encoding']==('base64' if family=='upbit' else 'utf8') for r in rows))
                    self.assertEqual(seat.lines[self.group['id']].metrics['pongs_sent'],1)

    async def native_session(self, request):
        # 回應每個訂閱的原生訊息，確認協議回顯後才正常關線。
        from aiohttp import web
        ws = web.WebSocketResponse(autoping=False)
        await ws.prepare(request)
        actual,expected = await ws.receive_json(),f.subscription(self.group)
        if request.match_info['market']=='upbit':
            self.assertTrue(actual[0]['ticket'])
            expected[0] = actual[0]
        self.assertEqual(actual,expected)
        for feed in self.group['feeds']:
            ack,payload = f.RuntimeTests.fixture(None,request.match_info['market'],7)
            for obj in (ack,payload):
                if not obj:
                    continue
                asset = next(token for token in ('BTC','ETH','SOL','GRT') if token in feed['symbol'])
                raw = json.dumps(obj).replace('BTC',asset)
                if feed['exchange']=='upbit':
                    await ws.send_bytes(raw.encode())
                else:
                    await ws.send_str(raw.replace('btcusdt',feed['symbol'].lower()))
        await ws.ping(b'echo')
        msg = await ws.receive(timeout=2)
        self.assertEqual((msg.type,msg.data),(aiohttp.WSMsgType.PONG,b'echo'))
        await ws.close()
        return ws

    async def test_server_ping_echo_then_close(self):
        # 已收到的服務端 Ping 逐位元組回覆，關線時不製造行情。
        for family in ('binance','bybit','okx','coinbase','upbit'):
            pulse,line = self.fixture(family)
            ws = AsyncMock(close_code=1006)
            ws.exception = Mock(return_value=None)
            ws.receive.side_effect = [SimpleNamespace(type=aiohttp.WSMsgType.PING,data=b'abc'),
                                      SimpleNamespace(type=aiohttp.WSMsgType.CLOSE)]
            with self.assertRaisesRegex(ConnectionError,'1006'):
                await pulse.run(ws,'fixture')
            ws.pong.assert_awaited_once_with(b'abc')
            ws.ping.assert_not_awaited()
            self.assertEqual(pulse.count,0)

    async def test_no_duplicate_protocol_ping_and_late_reply(self):
        # Bybit 及 OKX 只送應用層，遲到的協議 Pong 不能解除另一個探測。
        for family in ('binance','bybit','okx','coinbase','upbit'):
            pulse,line = self.fixture(family)
            ws = AsyncMock()
            await pulse.send(ws,time.monotonic())
            old = pulse.pending
            if family in ('bybit','okx'):
                ws.send_str.assert_awaited_once_with(pulse.cls.application_heartbeat)
                ws.ping.assert_not_awaited()
            else:
                ws.ping.assert_awaited_once_with(old)
                ws.send_str.assert_not_awaited()
            pulse.worker.spool.written = 2
            next(iter(pulse.stats.values()))['last_delivery'] = 2
            await pulse.timeout(ws,time.monotonic())
            self.assertFalse(line.failed_session)
            if old is not None:
                pulse.pong(old)
                self.assertIsNotNone(pulse.sent)
            await pulse.timeout(ws,time.monotonic())
            self.assertEqual(line.failed_session,'s')
            pulse.pong(pulse.pending)
            self.assertIsNone(pulse.sent)
            self.assertIsNone(line.failed_session)
            self.assertEqual(line.refresh_at,line.expires_at)

    async def test_quota_wait_is_interruptible_on_joint_failure(self):
        # 低優先級等待收到共同故障事件後可立即重新競爭名額。
        pulse,line = self.fixture('bybit')
        task = asyncio.create_task(line.wait_quota(300,pulse.group,1,1))
        await asyncio.sleep(0)
        pulse.worker.uncovered.update(pulse.stats)
        line.priority_changed.set()
        await asyncio.wait_for(task,1)
        self.assertEqual(line.priority(pulse.group,1),0)

    async def test_healthy_sockets_have_no_ten_minute_deadline(self):
        # 只有 Binance 依硬期限建立候選，恢復的心跳候選不持續重試。
        for family in ('bybit','okx','coinbase','upbit'):
            pulse,line = self.fixture(family)
            line.connected(pulse.group)
            self.assertIsNone(line.refresh_at)
            line.suspect('s')
            line.candidate = ({},None)
            line.scheduled_until = time.time()+100
            line.close = AsyncMock()
            line.recovered('s')
            await line.refresh(time.time())
            self.assertIsNone(line.candidate)
            self.assertIsNone(line.refresh_at)


class BudgetTests(TestCase):
    def setUp(self):
        # 每個案例使用同一主機出口的實體 WAL 供兩個獨立排程連線使用。
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)/'schedule.sqlite'
        self.cfg = f.group_config('binance')
        self.a = self.open()

    def open(self, archive=None):
        # 連線關閉不影響其他席位的持久用量。
        schedule = f.Schedule(self.path,self.cfg,archive)
        self.addCleanup(schedule.close)
        return schedule

    def test_budget_priority_alias_and_cooldown(self):
        # 舊程式可見兩個舊鍵，同次握手只扣一份長窗，切換後的鍵不依賴容量。
        now = time.time()
        upgrade.legacy_window(self.path.resolve(),now+300)
        self.a.now = lambda: now
        b = self.open()
        b.now = lambda: now+1
        self.assertTrue(self.a.connection('binance'))
        with b.db:
            for cap in (150,300):
                b.db.executemany('INSERT INTO usage VALUES(?,?,1,0)',[(f'ws:binance:300:{cap}',now-30)]*112)
        plan = handshake.budget(self.a.db,self.cfg,now+1,2)
        self.assertEqual(plan['windows'][300]['used'],113)
        self.assertAlmostEqual(plan['wait'],269,places=3)
        self.assertFalse(b.connection('binance',2))
        self.assertTrue(b.connection('binance-futures',0))
        self.assertEqual(handshake.budget(b.db,self.cfg,now+1)['windows'][300]['used'],114)
        self.a.pause_ws(120)
        self.assertGreaterEqual(b.connection_delay('binance',0),119)
        self.assertEqual(handshake.budget(b.db,self.cfg,now+305)['windows'][300]['limit'],240)
        self.cfg['redundancy']['ws_attempts_per_5min'] = 80
        self.assertEqual(handshake.budget(b.db,self.cfg,now+1)['windows'][300]['used'],114)

    def test_no_double_debit_or_concurrent_retirement(self):
        # 調整本機容量仍保留歷史，A/B 不可同時退役同一來源。
        b = self.open()
        self.assertTrue(self.a.connection('binance'))
        self.assertTrue(self.a.switch_permit('binance/trade'))
        self.assertFalse(b.switch_permit('binance/trade'))
        self.assertTrue(b.switch_permit('binance/depth'))
        self.assertEqual(b.db.execute("SELECT count(*) FROM usage WHERE scope LIKE 'ws:%'").fetchone()[0],2)

    def test_rest_throttle_survives_late_headers(self):
        # 一個請求已經限流時，前一個成功回應不能覆蓋同市場硬冷卻。
        job = dict(id='missing',market='binance',request_id='x')
        self.a.finish('A',job,False,120)
        name = worker.adapter('binance').rest_policy.used_weight_header
        self.a.finish('B',job,True,headers={name:'3'})
        self.assertFalse(self.a.reserve('binance','depthSnapshot',1))
        row = self.a.db.execute("SELECT used FROM cooldown WHERE scope='rest:binance'").fetchone()
        self.assertEqual(row,(-1,))

    def test_startup_is_scoped_and_oi_transfers_without_duplicates(self):
        # 舊排程已全數成功，新歸檔仍須新快照。OI 到期時間不變，只有一個持租者。
        now = time.time()
        with self.a.db:
            self.a.db.execute('UPDATE jobs SET due=NULL')
            self.a.db.execute('INSERT INTO progress SELECT id,? FROM jobs',(now-100,))
            self.a.db.execute("UPDATE jobs SET due=? WHERE channel='openInterest' AND symbol='BTCUSDT'",(now+2,))
        self.a.prepare_fresh('archive')
        b = self.open('archive')
        c = self.open('archive')
        b.now = lambda: now+1
        ready = lambda m,s,ch: True
        self.assertIsNone(self.a.claim('old',ready))
        self.assertEqual(b.db.execute("SELECT count(*) FROM startup").fetchone()[0],8)
        snap = b.claim('run/A',ready)
        self.assertTrue(snap['warmup'])
        b.finish('run/A',snap,True)
        b.now = self.a.now = c.now = lambda: now+2
        only_oi = lambda m,s,ch: ch=='openInterest'
        self.assertIsNone(self.a.claim('old',only_oi))
        oi = b.claim('run/A',only_oi)
        self.assertEqual(oi['channel'],'openInterest')
        self.assertIsNone(c.claim('run/B',only_oi))
        b.finish('run/A',oi,True)
        self.assertIsNone(c.claim('run/B',only_oi))


class FeedTests(TestCase):
    def test_groups_heartbeat_and_partial_ack(self):
        # 每路只出現一次，Coinbase 只有 matches 額外訂 heartbeat，OKX 的 ACK 逐商品生效。
        total = routes = fixed = 0
        for ex,count in zip(('binance','bybit','okx','coinbase','upbit'),(12,8,12,3,2)):
            groups = f.feed_groups(f.group_config(ex))
            self.assertEqual(len(groups),count)
            names = [worker.key(v) for g in groups for v in g['feeds']]
            self.assertEqual(len(set(names)),len(names))
            total += len(names)
            routes += len(groups)
            for group in groups:
                first = group['feeds'][0]
                self.assertEqual(len({v['channel'] for v in group['feeds']}),1)
                if worker.adapter(first['exchange']).fixed_ping:
                    fixed += 1
                if ex=='coinbase':
                    self.assertEqual('heartbeat' in f.subscription(group)['channels'],first['channel']=='matches')
                if ex=='okx':
                    arg = f.subscription(group)['args'][0]
                    kind,members = f.classify_group(group,dict(event='subscribe',arg=arg))
                    self.assertEqual(kind,'ack')
                    self.assertEqual(len(members),4 if first['channel']=='liquidation-orders' else 1)
                    self.assertEqual('/business' in group['urls'][0],first['channel']=='trades-all')
        self.assertEqual((total,routes,fixed*2*3),(136,37,48))

    def test_quiet_trade_does_not_hide_a_subscription_failure(self):
        # 同一組 BTC 活躍，GRT 無成交可維持安靜，失去訂閱必須單獨揭露。
        cfg = f.group_config('binance')
        cfg['market_settings'] = {'binance':dict(symbols=['BTCUSDT','GRTUSDT'],channels=['trade'])}
        group, = f.feed_groups(cfg)
        states = {}
        for slot in 'AB':
            feeds = {worker.key(v):dict(connected=True,subscribed=True,session=slot,durable=10,
                     durable_us=999000000 if v['symbol']=='BTCUSDT' else 100000000) for v in group['feeds']}
            states[slot] = dict(updated=1000,written=10,feeds=feeds)
        low,hot = 'binance/GRTUSDT/trade','binance/BTCUSDT/trade'
        observations = status.coverage(cfg,states,1000)
        self.assertEqual((observations[hot]['status'],observations[low]['status']),('healthy','quiet'))
        for slot in 'AB':
            states[slot]['feeds'][low]['subscribed'] = False
        observations = status.coverage(cfg,states,1000)
        self.assertEqual((observations[hot]['status'],observations[low]['status']),('healthy','uncovered'))

    def test_sparse_okx_market_activity_is_not_a_trade(self):
        # 其他商品的清算可證明 SWAP 訂閱活著，沒有替指定商品新增任何一筆。
        group = next(g for g in f.feed_groups(f.group_config('okx')) if 'liquidation-orders' in g['id'])
        group['stats'] = {worker.key(v):dict(received=0) for v in group['feeds']}
        obj = dict(arg=dict(channel='liquidation-orders',instType='SWAP'),data=[dict(instId='ALT-USDT-SWAP')])
        self.assertFalse(list(worker.adapter('okex-swap').market_frames(json.dumps(obj),group['lookup'],group,'s')))
        self.assertTrue(all(health.activity(v)>0 and not v['received'] for v in group['stats'].values()))

    def test_shared_down_no_peer_requires_snapshot(self):
        # 共同失效時候選雖有多筆增量，仍需本次會話的快照才能重建 Coinbase 深度。
        feed = dict(exchange='coinbase',channel='level2_batch',symbol='BTC-USD')
        cand = dict(connected=True,subscribed=True,session='s',last_data_us=99000000,chain_ok=True,
                    probe=[[n,str(n),n,False] for n in (95,96,97)])
        args = feed,cand,{},99,0,f.config()['redundancy'],100,60
        self.assertFalse(health.candidate_ready(*args))
        cand['probe_snapshot'] = 94
        self.assertTrue(health.candidate_ready(*args))

    def test_both_stopped_depth_prioritizes_one_recovery(self):
        # 序號來源共同停滯時，不需要另一席先有資料才能開始修復。
        cfg = f.config()
        cfg['market_settings'] = {'binance-futures':dict(symbols=['BTCUSDT'],channels=['depth@0ms'])}
        groups = f.feed_groups(cfg)
        name = worker.key(groups[0]['feeds'][0])
        states = {s:dict(started=1,updated=1000,written=10,feeds={name:dict(connected=True,session=s,
                  subscribed=True,last_data_us=500000000,last_delivery=10)}) for s in 'AB'}
        samples = {s:health.snapshot(v,{},1000,cfg['redundancy']) for s,v in states.items()}
        issues,choices = health.diagnose(cfg,groups,states,samples,{},1000)
        self.assertTrue(all(issues.values()))
        plan = {}
        health.update_trial(plan,{g['id']:g for g in groups},states,samples,choices,cfg['redundancy'],1000)
        self.assertEqual(plan['trial']['action'],'open')

    def test_coinbase_spill_precision_and_reset(self):
        # 四、六、八路交錯，最早來源應從記憶體或暫存恢復，最後有效時間不能被其他來源取代。
        for count in (4,6,8):
            with closing(sqlite3.connect('')) as db:
                mapper = mapper_for('coinbase')(db)
                pending = PendingBooks(mapper,Mock())
                for number in range(count):
                    snap = coin('level2_batch','snapshot',str(number),bids=[['9','2'],['8.00000000000001','3']],
                                asks=[['11','1']],time='1970-01-01T00:00:01Z')
                    list(pending.consume(dict(snap,seq=number+1)))
                key = 'coinbase','BTC-USD','level2_batch'
                self.assertEqual(len(mapper.channels[key]['sources']),min(count,6))
                self.assertEqual(db.execute('SELECT count(*) FROM coinbase_books').fetchone()[0],max(0,count-6))
                update = coin('level2_batch','l2update','0',changes=[['buy','9','0']],time='1970-01-01T00:00:02Z')
                row, = list(pending.consume(dict(update,seq=20)))
                self.assertEqual(row[1]['bid_price'],Decimal('8.00000000000001'))
                self.assertFalse(mapper.issues['depth_before_snapshot'])
                self.assertEqual(pending.state((*key,'0')),(2000000,20))
                for number in range(1,count):
                    mapper.source_book(key,str(number))
                self.assertEqual(mapper.source_book(key,'0').last_update_time,2000000)
                pending.invalidate(*key)
                self.assertIsNone(pending.state((*key,'0')))
                self.assertEqual(db.execute('SELECT count(*) FROM coinbase_books').fetchone()[0],0)
                pending.reset()
                self.assertFalse(mapper.channels)
