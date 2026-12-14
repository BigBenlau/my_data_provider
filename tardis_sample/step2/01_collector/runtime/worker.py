"""固定 A/B 席位的原生收訊、REST 與耐久寫入。"""
import asyncio
import base64
from contextlib import nullcontext
import json
import os
from pathlib import Path
import random
import time
import uuid
import aiohttp
from common import LOG
from .network.transport import adapter, decode_frame, key, proxy_url, reason, retry_after
from ..storage.delivery import Spool
from .redundancy import feed_groups, identity, source_inventory
from .replicas.replica_protocol import subscription, classify_group, atoms
from .network.rest_schedule import Schedule
from .network.ws_rotation import GroupLines
from .heartbeat import Pulse
from .network.quiet_quote import probe_feed
from .network.capture_probe import sample


class Worker:
    """角色差異只在執行個體識別，沒有 A 或 B 專屬分支。"""
    def __init__(self, root, config, worker_id):
        # 讀取同一封存配置，恢復待交付資料與共用排程。
        # 建立本副本的 spool 與群組連線，各 worker 透過同一份排程協調 REST。
        self.root = Path(root); self.config = config; self.worker_id = worker_id
        self.options = config['redundancy']
        self.identity = identity(config); self.stop = asyncio.Event()
        self.spool = Spool(self.root / '_spool' / worker_id, self.options)
        from ..storage.segments.cohorts import schedule_path
        from .state import read
        manifest = read(self.root/'manifest.json')
        self.run_id = manifest.get('run_id','')
        self.cohort_id = manifest.get('cohort_id',self.run_id)
        self.owner = f"{self.cohort_id}/{worker_id}"
        self.schedule = Schedule(schedule_path(self.root), config, manifest.get('archive_id'))
        self.groups = feed_groups(config); self.draining = False
        self.route_cooldowns = {}
        self.loop_lag_ms = self.max_loop_lag_ms = 0
        from .network.depth_watch import DepthWatch
        self.depth = DepthWatch(self)
        self.uncovered = set()
        self.probe_group = None
        self.first_market_us = self.first_market_delivery = None
        self.lines = {g['id']: GroupLines(self,g) for g in self.groups}
        self.stats = {name: dict(connected=False, subscribed=False, received=0, session='', last_data_us=None)
                      for name in source_inventory(config)}
        self.proxy = proxy_url(config.get('proxy')); self.started = time.time()
        self.generation = uuid.uuid4().hex

    def event(self, feed, name, **details):
        # 連線狀態交給合併器寫入狀態日誌。
        # 把來源、事件名稱和本機接收時間放進 spool，沿同一條交付通道送出。
        self.spool.emit(dict(kind='event', event=name, details=details, **feed,
                             local_timestamp=time.time_ns() // 1000))

    async def stream(self, group):
        # 每組連線獨立重試；來源靜默不直接引發整個 worker 重啟。
        # 每次重連都有新的 session，群組中每個 feed 的當期收訊計數也隨之重設。
        failures = 0
        while not self.stop.is_set():
            excluded = [url for (name,url),until in self.route_cooldowns.items() if name == group['id'] and until > time.monotonic()]
            endpoint = await self.schedule.call('endpoint', group, excluded)
            if not endpoint:
                await asyncio.sleep(random.uniform(1,2))
                continue
            line = self.lines[group['id']]
            priority = line.priority(group,failures)
            delay = await self.schedule.call('connection_delay',group['feeds'][0]['exchange'],priority)
            if delay:
                await line.wait_quota(delay+random.uniform(.005,.12),group,priority,failures)
                continue
            if group.get('attempted'):
                line.metrics['reconnects'] += 1
            group['attempted'] = True
            line.metrics['attempts'] += 1
            session = uuid.uuid4().hex; received = 0
            self.event(group['feeds'][0], 'connect_attempt', endpoint=endpoint, group=group['id'], session=session)
            for feed in group['feeds']:
                group.get('stats', self.stats)[key(feed)].update(connected=False, subscribed=False, session=session, last_data_us=None, first_data_us=None,
                                             session_started_us=time.time_ns() // 1000, received=0, last_delivery=0,
                                             first_delivery=0, disk_confirmed_us=0, listed_at=0, depth_snapshot=0, depth_join=0, last_depth_u=None, probe_join=0, last_control_us=0, durable=0, durable_us=0, last_activity_us=0, probe=[], probe_u=None, probe_snapshot=0, chain_ok=True)
            error = None
            group['wire'] = dict(born=time.time(),peer=None)
            try:
                async with self.ws_http.ws_connect(endpoint, params=adapter(group['feeds'][0]['exchange']).query(group['feeds'][0]),
                        autoping=False, heartbeat=None, proxy=self.proxy, max_msg_size=8 * 1024**2) as ws:
                    received = await self.receive(ws, group, endpoint, session)
            except (aiohttp.ClientError, OSError, TimeoutError, ValueError, ConnectionError) as exc:
                line.metrics['disconnects'] += 1
                error = exc
                self.disconnect(group,session,endpoint,exc)
            finally:
                for feed in group['feeds']: group.get('stats', self.stats)[key(feed)]['connected'] = False
            valid = any(group.get('stats', self.stats)[key(f)]['last_data_us'] for f in group['feeds'])
            if not valid:
                await self.route_failed(group,endpoint,error,failures)
            short = time.time()-group['wire']['born']<90
            failures = failures+1 if not valid or short else 0
            if valid and short and failures>=2 and len(group['urls'])>1:
                self.route_cooldowns[group['id'],endpoint] = time.monotonic()+min(120,10*failures)
            await asyncio.sleep(random.uniform(.5, min(30, 2 ** min(failures + 1, 5))))

    def disconnect(self, group, session, endpoint, error):
        # 保留讀取時的第一個錯誤，避免關閉傳輸層時的例外遮蓋原始原因。
        line = self.lines[group['id']]
        states = group.get('stats',self.stats)
        now = time.time()
        wire = group['wire']
        wire.update(at=now,lifetime_s=round(now-wire['born'],3),loop_lag_ms=self.loop_lag_ms,
                    last_data_us=max((v.get('last_data_us') or 0 for v in states.values()),default=0),
                    last_control_us=max((v.get('last_control_us') or 0 for v in states.values()),default=0),
                    ping_us=line.metrics.get('last_ping_us'),pong_us=line.metrics.get('last_pong_us'),
                    disk_lag_ms=max((v.get('disk_lag_ms',0) for v in states.values()),default=0))
        line.last_error = dict(group=group['id'],session=session,endpoint=endpoint,reason=reason(error),wire=wire)
        LOG.warning('event=ws_disconnected worker=%s details=%s',self.owner,line.last_error)
        self.event(group['feeds'][0],'disconnected',**line.last_error)

    async def route_failed(self, group, endpoint, error, failures):
        # 網路暫時失敗只冷卻本 worker，不能讓另一條健康連線的路由被全域封鎖。
        # 握手 429 會通知共用配額排程；協議錯誤則記錄該端點不適用。
        if isinstance(error,aiohttp.WSServerHandshakeError) and error.status==429:
            delay = retry_after((error.headers or {}).get('Retry-After'),min(60,2**min(failures+1,6)))
            await self.schedule.call('pause_ws',max(1,delay))
            self.event(group['feeds'][0],'ws_rate_limited',endpoint=endpoint,group=group['id'],cooldown=delay)
        protocol = isinstance(error, aiohttp.WSServerHandshakeError) and error.status in (400,404,410,426)
        if str(error) == 'route_probe_no_matching_data' or protocol:
            await self.schedule.call('route_result', group, endpoint, False)
        self.route_cooldowns[(group['id'],endpoint)] = time.monotonic() + min(30,2 ** min(failures+1,5))

    async def receive(self, ws, group, endpoint, session):
        # 傳送一次多商品訂閱，之後只保留一個讀取者及一個期限計時器。
        response = getattr(ws,'_response',None)
        transport = getattr(getattr(response,'connection',None),'transport',None)
        if transport:
            group.setdefault('wire',{})['peer'] = transport.get_extra_info('peername')
        await ws.send_json(subscription(group))
        self.lines[group['id']].connected(group)
        return await Pulse(self,group,session).run(ws,endpoint)

    def control(self, group):
        # 控制封包只更新傳輸健康，不增加行情筆數或交接共同事件數。
        # 更新同組來源的最近控制訊息時間，使閒置行情和活躍連線可分辨。
        for feed in group['feeds']: group.get('stats', self.stats)[key(feed)]['last_control_us'] = time.time_ns() // 1000

    def check_subscription(self, group, started):
        # 訂閱逾時只處理有 ACK 的交易所；不能因冷門商品沒成交就斷線。
        # 依 adapter 的訂閱確認規則決定是否仍可等待該群組。
        cls = adapter(group['feeds'][0]['exchange'])
        if cls.requires_ack and time.monotonic() - started > 15:
            if any(not group.get('stats', self.stats)[key(f)]['subscribed'] for f in group['feeds']):
                raise TimeoutError('subscription_ack_timeout')

    def message(self, msg, group, endpoint, session):
        # 原文只存一次；解析失敗及非行情訊息交給狀態日誌。
        # 成功辨認的行情寫入 spool，回傳值供連線累計有效接收數。
        if msg.type not in (aiohttp.WSMsgType.TEXT, aiohttp.WSMsgType.BINARY): return 0
        received = time.time_ns() // 1000
        if msg.data in adapter(group['feeds'][0]['exchange']).text_heartbeat_replies:
            self.control(group)
            if 'pulse' in group:
                group['pulse'].pong()
            return 0
        feed = group['feeds'][0]
        cls = adapter(feed['exchange'])
        if feed['channel'] in cls.market_wide_channels:
            return sum(self.route_message(raw,group,endpoint,session,received,initial,obj)
                       for raw,initial,obj in cls.market_frames(msg.data,group['lookup'],group,session))
        return self.route_message(msg.data, group, endpoint, session, received)

    def route_message(self, raw, group, endpoint, session, received, initial=False, obj=None):
        # 將已路由的商品原文交給 spool，同一原始封包沿用同一接收時間。
        binary = isinstance(raw, bytes)
        if obj is None:
            obj = decode_frame(raw)
        probe = group.get('quote_probe')
        if probe and isinstance(obj,dict) and 'id' in obj and probe.reply(obj):
            self.control(group)
            return 0
        if group.get('list_ticket') and isinstance(obj,dict) and obj.get('method')=='LIST_SUBSCRIPTIONS':
            from .network.sparse_trade import listed
            listed(group,obj)
            return 0
        return self.route_native(raw,group,endpoint,session,received,initial,obj,binary)

    def route_native(self,raw,group,endpoint,session,received,initial,obj,binary):
        # 控制回應不計行情；已解碼行情在同一事件迴圈完成路由和交付。
        probe = group.get('quote_probe')
        kind, matching = classify_group(group, obj)
        if kind == 'error': raise ValueError(str(obj))
        if kind == 'ack':
            # 訂閱確認及對方心跳分開，稀疏頻道換線時兩者都要成立。
            for feed in matching: group.get('stats', self.stats)[key(feed)]['subscribed'] = True
            return 0
        if kind != 'data':
            self.application_control(group, obj)
            return 0
        feed = matching[0]
        record = dict(feed, kind='ws', session=session, local_timestamp=received, endpoint=endpoint,
                      worker_generation=self.generation, encoding='base64' if binary else 'utf8',
                      raw=base64.b64encode(raw).decode() if binary else raw)
        if feed['channel'] in adapter(feed['exchange']).optional_channels:
            for member in group['feeds']:
                group.get('stats',self.stats)[key(member)]['last_activity_us'] = received
        if initial:
            record['initial_channel_message'] = True
        record.pop('urls', None)
        # 完整驗證與事件指紋由合併器計算，收訊端完整保留原文。
        delivery = self.spool.emit(record)
        state = group.get('stats', self.stats)[key(feed)]
        state['last_delivery'] = delivery
        if probe and state is probe.raw:
            probe.market(obj['data'])
        if group.get('pulse') and (group['id']==self.probe_group or group['pulse'].line.candidate):
            sample(feed,obj,state,received,delivery)
        if state['last_data_us'] is None:
            if self.first_market_us is None:
                self.first_market_us,self.first_market_delivery = received,delivery
            state['first_delivery'] = delivery
            state['first_data_us'] = received
            self.event(feed, 'first_message', session=session, endpoint=endpoint)
        state.update(subscribed=True,last_data_us=received,received=state['received']+1)
        if state['received']==1 and group.get('pulse'):
            group['pulse'].recovery(received)
        if feed['channel'] in ('depth@0ms','depth@100ms','books'):
            self.depth.observe(group,feed,obj,state,received,delivery)
        return 1

    def application_control(self, group, obj):
        # 交易所辨識應用層控制資料，傳輸層只維護觀察時間。
        # 只有 adapter 認得的控制欄位才更新對應來源的健康狀態。
        if not isinstance(obj, dict):
            return
        if 'pulse' in group and (obj.get('op')=='pong' or obj.get('ret_msg')=='pong'):
            group['pulse'].pong()
        for feed in group['feeds']:
            fields = adapter(feed['exchange']).control_fields(feed, obj)
            if fields is not None:
                group.get('stats', self.stats)[key(feed)].update(fields, last_control_us=time.time_ns() // 1000)

    async def rest_loop(self):
        # 租約與預算跨副本共用；只有本次 claim 的 worker 發送請求。
        # 領取不到任務時稍後再試，避免副本競爭同一 REST 請求。
        while not self.stop.is_set():
            job = await self.schedule.call('claim', self.owner, self.rest_ready)
            if job is None:
                await asyncio.sleep(.2); continue
            try: await self.request(job)
            except (aiohttp.ClientError, TimeoutError, ValueError, OSError) as exc:
                if job['channel']=='depthSnapshot':
                    await self.schedule.call('snapshot_result',job,0,error=str(exc))
                await self.schedule.call('finish', self.owner, job, False)
                self.event(dict(exchange=job['market'], symbol=job['symbol'], channel=job['channel']),
                           'rest_error', reason=reason(exc))

    def rest_ready(self, market, symbol, channel):
        # 初始及定期深度快照都必須晚於本路訂閱收訊，否則快照無法銜接。
        settings = self.config['market_settings'].get(market)
        if not settings or (symbol and (symbol not in settings['symbols'] or channel not in settings['channels'])):
            return False
        depth = adapter(market).rest_policy.dependency(market, channel)
        if depth not in self.config['market_settings'][market]['channels']: return True
        # 若該任務依賴深度增量，必須在這個 worker 上看到相應來源已連線、已訂閱且有資料。
        state = self.stats.get('/'.join((market, symbol, depth)), {})
        return bool(state.get('connected') and state.get('subscribed') and state.get('last_data_us'))

    async def request(self, job):
        # REST 原文與請求邊界一起保存，供離線 mapper 重建快照前緩存。
        # 將回應關聯到這次請求識別，合併器按接收順序保存，mapper 則能找回請求時的增量。
        channel, market = job['channel'], job['market']
        policy = adapter(market).rest_policy
        endpoint, params = policy.request(self.config, market, job['symbol'], channel)
        depth_channel = policy.dependency(market, channel)
        depth_state = self.stats.get('/'.join((market, job['symbol'], depth_channel)), {}) if depth_channel else {}
        last_depth_u = depth_state.get('last_depth_u')
        started = time.time_ns() // 1000
        if channel==policy.snapshot:
            await self.schedule.call('snapshot_attempt',job,started)
        async with self.rest_http.get(endpoint, params=params, proxy=self.proxy,
                timeout=aiohttp.ClientTimeout(total=self.config['rest_timeout'])) as response:
            raw = await response.text(); received = time.time_ns() // 1000
            if response.status != 200:
                pause = retry_after(response.headers.get('Retry-After')) if response.status in policy.throttle_statuses else 5
                if channel==policy.snapshot:
                    await self.schedule.call('snapshot_result',job,started,error=f'HTTP {response.status}')
                await self.schedule.call('finish', self.owner, job, False, pause)
                self.event(dict(exchange=market, symbol=job['symbol'], channel=channel),
                           'rest_rate_limited' if response.status in policy.throttle_statuses else 'rest_error',
                           status=response.status, cooldown=pause)
                return
            if channel == policy.metadata_channel:
                data = await asyncio.to_thread(self.save_metadata,market,raw)
                await self.schedule.call('metadata', market, data)
            else:
                data = json.loads(raw)
                record = dict(kind='rest', exchange=market, symbol=job['symbol'], channel=channel, raw=raw,
                              time_unit=policy.time_unit, generated=True, session='rest', request_id=job['request_id'],
                              generation=started, worker_generation=self.generation, endpoint=endpoint,
                              request_started_us=started, local_timestamp=received)
                if job.get('warmup'):
                    record['archive_warmup'] = True
                atoms(record); sequence = self.spool.emit(record)
                # 租約完成前確保原文已進持久緩衝，避免下輪排程掩蓋未落盤回應。
                while self.spool.written < sequence:
                    if self.spool.error: raise self.spool.error
                    await asyncio.sleep(.01)
                if channel == policy.snapshot:
                    policy.check_snapshot(data, last_depth_u)
                    update = int(data['lastUpdateId'])
                    await self.schedule.call('snapshot_result',job,started,update)
                    if depth_channel in self.config['market_settings'][market]['channels']:
                        self.depth.snapshot(market,job['symbol'],update,started,sequence)
                self.stats[key(record)].update(connected=True, subscribed=True, last_data_us=received,
                                               received=self.stats[key(record)]['received'] + 1)
            await self.schedule.call('finish', self.owner, job, True, headers=dict(response.headers))

    def save_metadata(self, market, raw):
        # 只保留每市場最新一份完整規格，與十二路正式 REST 原文分開存放。
        import gzip
        import os
        from tempfile import NamedTemporaryFile
        from ..storage.segments.cohorts import schedule_path
        data = json.loads(raw)
        folder = schedule_path(self.root).parent
        path = folder/f'exchangeInfo-{market}.json.gz'
        with NamedTemporaryFile(dir=folder,delete=False) as output:
            try:
                with gzip.GzipFile(fileobj=output,mode='wb',compresslevel=1) as stream:
                    stream.write(raw.encode())
                output.flush()
                os.fsync(output.fileno())
                os.replace(output.name,path)
            finally:
                Path(output.name).unlink(missing_ok=True)
        return data

    def status(self):
        # 每個來源保留自己的收訊時間；REST 的健康由獨立探針讀取共用排程取得。
        # 回報程序起點、各線 session、已寫與已確認序號，獨立探針據此比較兩次心跳的進度。
        if self.spool.error: raise self.spool.error
        return dict(run_id=self.run_id,cohort_id=self.cohort_id,worker_generation=self.generation,
                    depth=self.depth.summary,first_market_us=self.first_market_us,first_market_delivery=self.first_market_delivery,
                    loop_lag_ms=self.loop_lag_ms,max_loop_lag_ms=self.max_loop_lag_ms,
                    queue_peak=self.spool.high_water,worker=self.worker_id, pid=os.getpid(), started=self.started, updated=time.time(), identity=self.identity,
                    draining=self.draining, feeds=self.stats, lines={g:v.status() for g,v in self.lines.items() }, enqueued=self.spool.seq, written=self.spool.written,
                    ack=self.spool.ack, pending_bytes=self.spool.bytes, memory_bytes=self.spool.queued_bytes,
                    spool_capacity_waits=self.spool.capacity_waits, written_bytes=self.spool.written_bytes, pending_records=self.spool.written-self.spool.ack,
                    oldest_pending_s=max(0, time.time() - self.spool.oldest_us / 1e6) if self.spool.oldest_us else 0)

    async def watchdog(self):
        # 定期檢查背景 spool 寫入錯誤，觸發席位正常收尾。
        # 看到本 worker 的 .drain 檔就設定停止事件，讓收訊任務走正常收尾。
        while not self.stop.is_set():
            if self.spool.error:
                raise self.spool.error
            start = time.monotonic()
            await asyncio.sleep(1)
            self.loop_lag_ms = round(max(0,time.monotonic()-start-1)*1000,2)
            self.max_loop_lag_ms = max(self.max_loop_lag_ms,self.loop_lag_ms)

    async def execute(self):
        # WS 與 REST 分開連線池，避免長連線佔滿 REST 的連線名額。
        # 只有設定了 REST 任務才開第二個用戶端，離開上下文時關閉連線池。
        timeout = aiohttp.ClientTimeout(total=None, connect=10, sock_connect=10)
        async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=0), timeout=timeout) as self.ws_http:
            # 純 WebSocket 訂閱只需要行情連線池。
            rest = (aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=10), timeout=timeout)
                    if self.schedule.has_rest_jobs or probe_feed(self.config) in self.stats else nullcontext())
            async with rest as self.rest_http:
                await self.lifecycle()

    async def lifecycle(self):
        # 正常 drain 先停止收訊，再排空 spool；逾時仍保留磁碟待交付資料。
        sender = asyncio.create_task(self.sender()); watcher = asyncio.create_task(self.watchdog())
        control = asyncio.create_task(self.control_sender())
        captures = [asyncio.create_task(line.run()) for line in self.lines.values()]
        if hasattr(self,'depth') and self.config['family'] in ('binance','okx'):
            captures.append(asyncio.create_task(self.depth.run()))
        if self.rest_http is not None and self.schedule.has_rest_jobs:
            captures.extend(asyncio.create_task(self.rest_loop()) for _ in range(2))
        stop = asyncio.create_task(self.stop.wait())
        try:
            done, _ = await asyncio.wait([sender, watcher, control, stop, *captures], return_when=asyncio.FIRST_COMPLETED)
            for task in done: task.result()
        finally:
            # 取消行情任務並等它們離開後，sender 仍有機會補交最後已落盤的批次。
            self.draining = True; self.stop.set()
            # 控制程序也會交付狀態事件。確認所有生產者都已退出才固定最後一個序號。
            producers = [watcher,stop,control,*captures]
            for task in producers:
                task.cancel()
            await asyncio.gather(*producers,return_exceptions=True)
            self.capture_end_us_exclusive = time.time_ns()//1000 + 1
            await self.finish(sender)
