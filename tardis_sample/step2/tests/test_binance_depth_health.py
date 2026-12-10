"""用真正的合併、健康及排程入口複核 Binance 分岔和低流動性一檔。"""
from contextlib import closing
from importlib import import_module
import asyncio
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

import test_redundancy as f
from common.depth_links import fork_anchors

quote = import_module('01_collector.runtime.network.quiet_quote')
status = import_module('01_collector.ops.status')
health = import_module('01_collector.ops.ws_health')
handover = import_module('01_collector.deploy.handover')
runtime = import_module('01_collector.runtime.worker')


def depth(previous, last):
    # 保留真實原文字段，讓兩席各有一條獨立且完整的更新鏈。
    record = f.event('depth@0ms',last)
    native = json.loads(record['raw'])
    native['data'].update(pu=previous,U=previous+1)
    return dict(record,raw=json.dumps(native))


class DepthProofs(unittest.TestCase):
    def test_late_join_after_report_and_restart(self):
        # 只有起點時不可宣布接通；重啟後到達的第二條匯合邊必須觸發重查。
        cfg = f.config()
        with tempfile.TemporaryDirectory() as root:
            with closing(f.MergeStore(root,cfg,continuous=True)) as store:
                for slot in ('A','B'):
                    f.send(store,slot,[depth(99,100)])
                f.send(store,'A',[depth(100,110)],2)
                f.send(store,'B',[depth(100,115)],2)
                f.send(store,'A',[depth(110,130)],3)
                with store.db:
                    store.db.execute('UPDATE gaps SET created=0')
                self.assertTrue(f.Monitor(store,cfg).resolve_gaps())
                self.assertEqual(store.db.execute('SELECT count(*) FROM fork_proofs').fetchone()[0],0)
            with closing(f.MergeStore(root,cfg,continuous=True)) as store:
                f.send(store,'B',[depth(115,130)],3)
                monitor = f.Monitor(store,cfg)
                self.assertEqual(monitor.resolve_gaps(),[])
                self.assertEqual(store.db.execute('SELECT before_u,after_u FROM fork_proofs').fetchall(),[(100,130)])
                self.assertEqual(monitor.snapshot_requests(),[])
                self.assertEqual(store.db.execute('SELECT count(*) FROM fork_watch').fetchone()[0],0)

    def test_joint_native_gap_stays_uncovered(self):
        # 兩席都有同一跳躍，後方即使持續有行情，也不能撤銷缺口和快照要求。
        cfg = f.config()
        with tempfile.TemporaryDirectory() as root, closing(f.MergeStore(root,cfg,continuous=True)) as store:
            for slot in ('A','B'):
                f.send(store,slot,[depth(99,100),depth(125,130),depth(130,150)])
            with store.db:
                store.db.execute('UPDATE gaps SET created=0')
            monitor = f.Monitor(store,cfg)
            monitor.resolve_gaps()
            self.assertEqual(set(store.db.execute('SELECT worker,resolved FROM gaps')),
                             {('A',2),('B',2),('__merged__',2)})
            self.assertEqual(len(monitor.snapshot_requests()),1)

    def test_proof_requires_both_anchors_and_strict_edges(self):
        # 共終點沒有共起點、重置、自環或較大但不連通的 u 均不足為證。
        parents = {110:[100],115:[99],100:[100]}
        children = {110:[130],115:[130]}
        lookup = lambda d: lambda u: d.get(u,())
        self.assertIsNone(fork_anchors(110,115,lookup(parents),lookup(children)))
        parents[115] = [100]
        children[115] = [129,115]
        self.assertIsNone(fork_anchors(110,115,lookup(parents),lookup(children)))
        children[129] = [130]
        self.assertEqual(fork_anchors(110,115,lookup(parents),lookup(children)),(100,130))


def spot_state(age, now):
    # 每席在同一會話有已持久的一檔和其他商品的近期活動。
    raw = dict(session='live',connected=True,subscribed=True,session_started_us=int((now-900)*1e6),
               last_data_us=int((now-age)*1e6),last_delivery=3,durable=3,durable_us=int((now-age)*1e6),
               last_activity_us=int(now*1e6),quote_check=dict(session='live'))
    return dict(started=now-900,updated=now,written=3,feeds={quote.FEED:raw})


class QuietHealth(unittest.TestCase):
    def setUp(self):
        # 正式市場配置讓同一組 BTC 與 GRT 共用 WebSocket。
        self.cfg = f.group_config('binance')
        self.now = time.time()
        self.feed = dict(exchange='binance',symbol='GRTUSDT',channel='bookTicker')

    def test_quiet_degraded_confirmed_failure_and_handover(self):
        # 被動安靜、訂閱仍在、REST 一致及確定兩席失效分開呈報。
        states = {s:spot_state(100,self.now) for s in ('A','B')}
        cover = lambda: status.coverage(self.cfg,states,self.now)[quote.FEED]
        self.assertEqual(cover()['status'],'quiet')
        for state in states.values():
            raw = state['feeds'][quote.FEED]
            raw['last_data_us'] = raw['durable_us'] = (self.now-472)*1e6
            raw['quote_check'].update(listed_at=self.now-5,rest='match',rest_at=self.now-10)
            self.assertEqual(handover.evidence(self.cfg,self.feed,state,raw,self.now),'quiet')
        self.assertEqual(cover()['seats'],{'A':'verified_quiet','B':'verified_quiet'})
        states['A']['feeds'][quote.FEED]['quote_check']['rest'] = 'unavailable'
        self.assertNotEqual(handover.evidence(self.cfg,self.feed,states['A'],states['A']['feeds'][quote.FEED],self.now),'quiet')
        for state in states.values():
            state['feeds'][quote.FEED]['quote_check']['listing'] = 'missing'
        self.assertEqual(cover()['status'],'uncovered')
        states['A'] = spot_state(2,self.now)
        self.assertEqual(cover()['status'],'degraded')
        states['B']['feeds'][quote.FEED]['quote_check'].pop('listing')
        self.assertEqual(cover()['status'],'degraded')

    def test_no_baseline_stalled_disk_and_other_symbols(self):
        # 新會話、未落盤或其他商品都不可借 GRT 的靜默例外通過交接。
        state = spot_state(400,self.now)
        raw = state['feeds'][quote.FEED]
        raw['quote_check'].update(listed_at=self.now,rest='match',rest_at=self.now)
        state['written'] = 2
        self.assertEqual(status.seat_reason(self.cfg,state,self.feed,self.now),'awaiting_disk')
        state['written'] = 3
        for name in ('binance/BTCUSDT/bookTicker','binance-futures/GRTUSDT/bookTicker'):
            market,symbol,channel = name.split('/')
            state['feeds'][name] = raw
            self.assertEqual(status.seat_reason(self.cfg,state,dict(exchange=market,symbol=symbol,channel=channel),self.now),'silent')
        raw['last_delivery'] = raw['durable'] = 0
        self.assertEqual(handover.evidence(self.cfg,self.feed,state,raw,self.now),'no_market_sample')

    def test_healthcheck_repairs_only_verified_missing_subscription(self):
        # A 只有沒有成交，B 仍安靜時不開候選；A 收到明確失訂回應才修復該線。
        states = {s:spot_state(472,self.now) for s in ('A','B')}
        for state in states.values():
            state['feeds'][quote.FEED]['quote_check'].update(listed_at=self.now,rest='match',rest_at=self.now)
        samples = {s:health.snapshot(v,{},self.now,self.cfg['redundancy']) for s,v in states.items()}
        group = dict(id='spot-book',feeds=[self.feed])
        run = lambda: health.diagnose(self.cfg,[group],states,samples,{},self.now)
        self.assertEqual(run(),({'A':[],'B':[]},[]))
        states['A']['feeds'][quote.FEED]['quote_check']['listing'] = 'missing'
        issues,choices = run()
        self.assertTrue(issues['A'])
        self.assertEqual(choices,[('A','spot-book',quote.FEED,'live')])

    def test_missing_after_reconnect_and_disk_wait(self):
        # 兩席均已 ACK 卻沒有第一筆 GRT 時，明確失訂仍要可修復；磁碟積壓不可用換線處理。
        states = {s:spot_state(400,self.now) for s in ('A','B')}
        previous = {}
        for slot,state in states.items():
            raw = state['feeds'][quote.FEED]
            raw.update(last_delivery=0,durable=0,last_data_us=None,durable_us=0)
            raw['quote_check']['listing'] = 'missing'
            previous[slot] = dict(started=state['started'],feeds={quote.FEED:dict(unconfirmed_since=self.now-40)})
        samples = {s:health.snapshot(v,previous[s],self.now,self.cfg['redundancy']) for s,v in states.items()}
        group = dict(id='book',feeds=[self.feed])
        _,choices = health.diagnose(self.cfg,[group],states,samples,previous,self.now)
        self.assertEqual({c[0] for c in choices},{'A','B'})
        raw = spot_state(400,self.now)['feeds'][quote.FEED]
        peer = health.snapshot(spot_state(3,self.now),{},self.now,self.cfg['redundancy'])
        peer['feeds'][quote.FEED]['progress'] = True
        own = dict(written=2,stalled=False,feeds={quote.FEED:{}})
        choices = []
        health.check_silent_quote(quote.FEED,raw,own,peer,{'streak':2},self.now,60,'A','book',{'A':[]},choices)
        self.assertFalse(choices)

    def test_quiet_candidate_with_group_and_no_host_packages(self):
        # 120 秒候選在自身 GRT 已落盤、WS 和 REST 證據均有效後可接手；主機查詢只需標準庫。
        cfg = self.cfg
        active = spot_state(150,self.now)['feeds']
        candidate = spot_state(65,self.now)['feeds']
        raw = candidate[quote.FEED]
        raw.update(session='candidate',session_started_us=(self.now-75)*1e6,chain_ok=True)
        raw['quote_check'].update(session='candidate',listing='present',listed_at=self.now-35,
                                  rest='match',rest_at=self.now-5)
        group = dict(id='book',feeds=[self.feed])
        line = runtime.GroupLines(SimpleNamespace(spool=SimpleNamespace(written=3),options=cfg['redundancy']),group)
        line.active,line.candidate,line.opened = (active,None),(candidate,None),self.now-75
        self.assertTrue(line.ready(self.now))
        raw['last_delivery'] = 4
        self.assertFalse(line.ready(self.now))
        raw['last_delivery'] = 3
        active[quote.FEED]['last_data_us'] = self.now*1e6
        self.assertFalse(line.ready(self.now))
        subprocess.run([sys.executable,'-S','-B','-c',
                        "import importlib; [importlib.import_module('01_collector.'+m) for m in ('ops.status','deploy.rotate')]"],
                       cwd=Path(__file__).resolve().parents[1],check=True)


class QuoteProtocol(unittest.IsolatedAsyncioTestCase):
    async def wait_for_match(self, worker):
        # 等待正常 worker 寫盤及獨立的 REST 比價，並替本機網路測試設上限。
        while worker.stats[quote.FEED].get('quote_check',{}).get('rest')!='match':
            await asyncio.sleep(.02)

    async def serve_stream(self, request):
        # 模擬 GRT 僅推一次，BTC 持續收訊，同線仍須取得正確的 LIST 回應。
        from aiohttp import web
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json(dict(id=1,result=None))
        await ws.send_json(self.message('GRTUSDT'))
        while not ws.closed:
            await ws.send_json(self.message('BTCUSDT'))
            try:
                msg = await ws.receive(timeout=.02)
            except asyncio.TimeoutError:
                continue
            if msg.type!=web.WSMsgType.TEXT:
                break
            req = json.loads(msg.data)
            self.assertEqual(req['method'],'LIST_SUBSCRIPTIONS')
            await ws.send_json(dict(id=req['id'],result=[quote.STREAM,'btcusdt@bookTicker']))
        return ws

    def message(self, symbol):
        # 單一原生現貨一檔更新，價量字串與 REST 可有不同小數位。
        return dict(stream=symbol.lower()+'@bookTicker',data=dict(s=symbol,b='10',B='2',a='11',A='3',u=1))

    async def test_probe_on_busy_socket_does_not_archive_control(self):
        # 正常入口處理 WS 協議、共享配額、HTTP 比價，只有交易所 WS 行情才進 spool。
        import aiohttp
        from aiohttp import web
        async def book(request):
            # 診斷只准查單一現貨商品。
            self.assertEqual(request.query['symbol'],'GRTUSDT')
            return web.json_response(dict(symbol='GRTUSDT',bidPrice='10.0',bidQty='2',askPrice='11',askQty='3.0'))
        app = web.Application()
        app.router.add_get('/stream',self.serve_stream)
        app.router.add_get('/ticker/bookTicker',book)
        runner = web.AppRunner(app)
        await runner.setup()
        self.addAsyncCleanup(runner.cleanup)
        site = web.TCPSite(runner,'127.0.0.1',0)
        await site.start()
        base = 'http://127.0.0.1:'+str(runner.addresses[0][1])
        cfg = f.group_config('binance')
        cfg['redundancy'].update(flush_seconds=.005,min_free_gib=.00001)
        cfg['rest']['binance'] = base
        with tempfile.TemporaryDirectory() as tmp, patch.object(quote,'LIST_AFTER',.15), patch.object(quote,'REST_AFTER',.42):
            worker = runtime.Worker(tmp,cfg,'A')
            try:
                group = next(g for g in worker.groups if quote.FEED in {runtime.key(v) for v in g['feeds']})
                group['stats'] = {runtime.key(v):worker.stats[runtime.key(v)] for v in group['feeds']}
                async with aiohttp.ClientSession() as client, client.ws_connect(base+'/stream',autoping=False) as ws:
                    worker.proxy,worker.rest_http = None,client
                    read = asyncio.create_task(worker.receive(ws,group,base,'one'))
                    try:
                        await asyncio.wait_for(self.wait_for_match(worker),4)
                        self.assertEqual(worker.stats[quote.FEED]['quote_check']['listing'],'present')
                    finally:
                        read.cancel()
                        await asyncio.gather(read,return_exceptions=True)
                worker.spool.close()
                rows = [r['record'] for r in f.pending(worker.spool) if r['record']['kind']!='event']
                self.assertEqual([r['kind'] for r in rows if r['symbol']=='GRTUSDT'],['ws'])
                self.assertGreater(sum(r['symbol']=='BTCUSDT' for r in rows),1)
            finally:
                worker.spool.close()
                worker.spool.close_database()
                worker.schedule.close()

    async def test_list_and_distinct_rest_samples(self):
        # 使用相同請求 ID 以外的回覆、重複 REST 樣本或純格式差都不會誤報。
        now = time.time()
        raw = spot_state(350,now)['feeds'][quote.FEED]
        probe = quote.SpotBookProbe(None,raw,'live')
        ws = AsyncMock()
        probe.market(dict(b='10',B='2',a='11',A='3'))
        await probe.listing(ws,now)
        ws.send_json.assert_awaited_once_with(dict(method='LIST_SUBSCRIPTIONS',id=2))
        self.assertFalse(probe.reply(dict(result=None,id=1)))
        self.assertTrue(probe.reply(dict(result=['btcusdt@bookTicker'],id=2)))
        self.assertEqual(probe.check['listing'],'missing')
        await probe.listing(ws,now+61)
        probe.reply(dict(result=[quote.STREAM],id=3))
        self.assertEqual(probe.check['listing'],'present')
        same = ['10.00','2.0','11.0','3']
        probe.compare(dict(at=now,book=same),now)
        self.assertEqual(probe.check['rest'],'match')
        for at in (now+10,now+10,now+11):
            probe.compare(dict(at=at,book=[*same[:3],'4']),at)
            self.assertEqual(probe.check['rest'],'confirming')
        probe.compare(dict(at=now+20,book=[*same[:3],'4']),now+20)
        self.assertEqual(probe.check['rest'],'mismatch')
        probe.market(dict(b='10',B='2',a='11',A='4'))
        self.assertNotIn('rest',probe.check)
        await probe.listing(ws,now+61)
        await probe.listing(ws,now+72)
        self.assertEqual(probe.check['listing'],'timeout')
        self.assertTrue(probe.reply(dict(result=[quote.STREAM],id=4)))
        self.assertEqual(probe.check['listing'],'timeout')

    async def test_response_uses_original_session_and_is_never_market_data(self):
        # 確認查詢回應繞過行情寫入；HTTP 期間若同商品收到新報價便丟棄舊觀察。
        now = time.time()
        raw = spot_state(400,now)['feeds'][quote.FEED]
        worker = SimpleNamespace(spool=SimpleNamespace(written=3,emit=Mock()),schedule=AsyncMock(),owner='slot',control=Mock())
        probe = quote.SpotBookProbe(worker,raw,'live')
        group = dict(quote_probe=probe)
        await probe.listing(AsyncMock(),now)
        self.assertEqual(runtime.Worker.route_message(worker,json.dumps(dict(id=2,result=[quote.STREAM])),
                                                     group,'ws','live',now),0)
        worker.spool.emit.assert_not_called()
        async def response(*args):
            # 模擬請求尚在等候時 WebSocket 交付了更新。
            raw['last_delivery'] = 4
            return dict(at=now,book=['10','2','11','3'])
        worker.schedule.call.side_effect = response
        await probe.rest(now)
        self.assertNotIn('rest',probe.check)

    def test_lease_shared_budget_and_no_market_job(self):
        # 兩個真實 SQLite 連線共用一筆樣本，過期租約不能覆蓋新結果或漏傳 429。
        cfg = f.config()
        cfg['redundancy']['rest_concurrency'] = 1
        with tempfile.TemporaryDirectory() as tmp, closing(f.Schedule(Path(tmp)/'s',cfg)) as a, closing(f.Schedule(Path(tmp)/'s',cfg)) as b:
            symbol = 'GRTUSDT'
            first = a.claim_quote('A',symbol,0)
            self.assertIsNone(b.claim_quote('B',symbol,0))
            self.assertIsNone(b.claim('B'))
            self.assertFalse(b.db.execute("SELECT 1 FROM jobs WHERE channel LIKE '%bookTicker%'").fetchone())
            values = ['10','2','11','3']
            self.assertTrue(a.finish_quote(symbol,first,values,0,{}))
            self.assertEqual(b.claim_quote('B',symbol,0),dict(at=first['at'],book=values))
            self.assertEqual(b.db.execute("SELECT sum(weight) FROM usage WHERE scope='rest:binance'").fetchone()[0],2)
            second = b.claim_quote('B',symbol,first['at']+0.000001)
            self.assertFalse(a.finish_quote(symbol,first,None,0,{}))
            self.assertTrue(b.finish_quote(symbol,second,None,120,{}))
            self.assertIsNone(a.claim_quote('A',symbol,second['at']+1))
            self.assertFalse(a.db.execute("SELECT 1 FROM progress WHERE id LIKE '%bookTicker%'").fetchone())

    async def test_waiting_peer_reuses_completed_result(self):
        # A 查詢期間 B 等待，B 下輪須取 A 的樣本，不能再次派送 HTTP。
        cfg = f.config()
        with tempfile.TemporaryDirectory() as tmp, closing(f.Schedule(Path(tmp)/'s',cfg)) as shared:
            now = time.time()
            claim = shared.claim_quote('A','GRTUSDT',0)
            raw = spot_state(400,now)['feeds'][quote.FEED]
            probe = quote.SpotBookProbe(SimpleNamespace(schedule=shared,owner='B',spool=SimpleNamespace(written=3)),raw,'live')
            probe.market(dict(b='10',B='2',a='11',A='3'))
            await probe.rest(now)
            self.assertEqual(probe.check['rest'],'waiting')
            shared.finish_quote('GRTUSDT',claim,['10','2','11','3'],0,{})
            await probe.rest(now+10)
            self.assertEqual(probe.check['rest'],'match')
            self.assertEqual(shared.db.execute("SELECT sum(weight) FROM usage WHERE scope='rest:binance'").fetchone()[0],2)
