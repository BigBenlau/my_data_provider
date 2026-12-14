"""每條線一個收訊者、一個期限計時器。控制訊息與持久行情分開計數。"""
import asyncio
import time
import aiohttp
from common import LOG
from .network.transport import adapter
from .network.quiet_quote import probe_feed, SpotBookProbe


class Pulse:
    def __init__(self, worker, group, session):
        # 不同連線的探測、重試、延遲和前次落盤證據彼此獨立。
        self.worker,self.group,self.session = worker,group,session
        self.feed = group['feeds'][0]
        self.cls = adapter(self.feed['exchange'])
        self.stats = group['stats']
        self.line = worker.lines[group['id']]
        self.metrics = self.line.metrics
        self.started = self.last_wire = self.last_ping = time.monotonic()
        self.sent = self.retry = None
        self.count = 0
        self.pending = False
        self.ack_checked = False
        self.route = None

    def pong(self, payload=None):
        # 應用層回覆只解除相應的應用層探測，協議層必須回顯本次 payload。
        self.metrics['pongs_received'] += 1
        self.metrics['last_pong_us'] = time.time_ns()//1000
        if self.sent is None or payload != self.pending:
            return
        self.metrics['rtt_ms'] = round((time.monotonic()-self.sent)*1000,2)
        self.sent = self.retry = None
        self.line.recovered(self.session)

    async def send(self, ws, now):
        # 活躍時只保留 Bybit 的 JSON ping，其餘連線只在閒置時探測。
        self.last_ping = self.sent = now
        self.before = self.worker.spool.written
        self.pending = None if self.cls.application_heartbeat else str(time.monotonic_ns()).encode()
        self.metrics['pings_sent'] += 1
        self.metrics['last_ping_us'] = time.time_ns()//1000
        if self.pending is None:
            await ws.send_str(self.cls.application_heartbeat)
        else:
            await ws.ping(self.pending)

    async def timeout(self, ws, now):
        # 未收到 Pong 時先核對本線落盤進度。持續失聯時維持舊接收者，另開候選。
        durable = any(self.before < s.get('durable',0) <= self.worker.spool.written or
                      self.before < s.get('last_delivery',0) <= self.worker.spool.written for s in self.stats.values())
        self.metrics['probe_timeouts'] += 1
        if not self.retry:
            LOG.warning('event=probe_unconfirmed group=%s durable=%s',self.group['id'],durable)
        if not durable or self.retry:
            if not self.line.suspect(self.session):
                raise TimeoutError('candidate_probe_timeout')
        self.retry = True
        await self.send(ws,now)

    async def timer(self, ws):
        # 按實際期限睡眠。已就緒的收訊結果先處理，無需在每筆行情建立等待任務。
        probe = self.feed['channel'] in self.cls.probe_channels and len(self.group['urls'])>1
        while True:
            due = self.last_ping if self.cls.fixed_ping else max(self.last_ping,self.last_wire)
            wake = self.sent+10 if self.sent is not None else due+self.cls.idle_seconds
            if not self.ack_checked:
                wake = min(wake,self.started+15)
            if probe and not self.count:
                wake = min(wake,self.started+20)
            await asyncio.sleep(max(0,wake-time.monotonic()))
            await asyncio.sleep(0)
            now = time.monotonic()
            if not self.ack_checked and now>=self.started+15:
                self.worker.check_subscription(self.group,self.started)
                self.ack_checked = True
            if probe and not self.count and now>=self.started+20:
                raise TimeoutError('route_probe_no_matching_data')
            if self.sent is not None:
                if now>=self.sent+10:
                    await self.timeout(ws,now)
            elif now-(self.last_ping if self.cls.fixed_ping else max(self.last_ping,self.last_wire))>=self.cls.idle_seconds:
                await self.send(ws,now)

    def recovery(self, received):
        # 計算重新收到有效行情的耗時，候選握手及單純收到 ACK 均不計。
        failure = getattr(self.line,'last_error',None)
        if failure and 'recovery_ms' not in failure and failure['session']!=self.session:
            failure.update(recovered_session=self.session,recovery_ms=max(0,received/1000-failure['wire']['at']*1000))

    async def read(self, ws, endpoint):
        # 唯一收訊者依原始順序交付。大量已緩存訊息也會定期讓出事件迴圈。
        turn = 0
        while not self.worker.stop.is_set():
            msg = await ws.receive()
            self.last_wire = time.monotonic()
            if msg.type == aiohttp.WSMsgType.PING:
                await ws.pong(msg.data)
                self.metrics['pongs_sent'] += 1
                self.worker.control(self.group)
            elif msg.type == aiohttp.WSMsgType.PONG:
                self.pong(msg.data)
                self.worker.control(self.group)
            elif msg.type in (aiohttp.WSMsgType.TEXT,aiohttp.WSMsgType.BINARY):
                self.count += self.worker.message(msg,self.group,endpoint,self.session)
                if self.count and self.route is None:
                    self.route = asyncio.create_task(self.worker.schedule.call('route_result',self.group,endpoint,True))
            else:
                raw = msg.data if msg.type==aiohttp.WSMsgType.ERROR else ws.exception()
                self.group.setdefault('wire',{}).update(frame=msg.type.name,close_code=ws.close_code,
                    close_reason=str(getattr(msg,'extra',''))[:512],original=repr(raw)[:1024])
                raise ConnectionError(f'websocket_closed code={ws.close_code} error={raw}') from (
                    raw if isinstance(raw,BaseException) else None)
            turn += 1
            if turn%32==0:
                await asyncio.sleep(0)
        return self.count

    async def run(self, ws, endpoint):
        # 斷線、訂閱逾時或關機任一發生都完整回收計時器和該線的收訊任務。
        self.group['pulse'] = self
        for value in self.stats.values():
            value['connected'] = True
        tasks = [asyncio.create_task(self.read(ws,endpoint)),asyncio.create_task(self.timer(ws))]
        if self.feed['exchange']=='upbit' and self.feed['channel']=='trade' and 'upbit/KRW-GRT/trade' in self.stats:
            from .network.sparse_trade import list_subscriptions
            tasks.append(asyncio.create_task(list_subscriptions(ws,self.worker,self.group)))
        name = probe_feed(self.worker.config)
        if name in self.stats:
            probe = self.group['quote_probe'] = SpotBookProbe(self.worker,self.stats[name],self.session,
                                  lambda: self.line.candidate and self.line.candidate[0] is self.stats)
            tasks.append(asyncio.create_task(probe.run(ws)))
        try:
            done,_ = await asyncio.wait(tasks,return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
            return self.count
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks,return_exceptions=True)
            if self.route:
                await self.route
            self.group.pop('list_ticket',None)
            self.group.pop('pulse',None)
            self.group.pop('quote_probe',None)
