"""各席位依健康探針的決策管理現役及候選 WebSocket。"""
import asyncio
import time
from collections import Counter
from .transport import key


class GroupLines:
    def __init__(self, worker, group):
        # 每條線有自己的健康狀態，正式資料都經同一個耐久 spool。
        # 每個群組各自有現役與可選的候選連線，並接收健康檢查器指定的輪換意圖。
        self.worker = worker
        self.base = group
        self.active = self.candidate = None
        self.token = None
        self.order = {}
        self.wake = asyncio.Event()
        self.priority_changed = asyncio.Event()
        self.completed = None
        self.scheduled_until = 0
        self.refresh_at = self.expires_at = None
        self.reason = None
        self.failed_session = None
        self.metrics = Counter()
        self.emergency_until = 0
        self.depth_session = None
        self.last_error = None

    def next_refresh(self, now):
        # 只有 Binance 有 24 小時硬期限。兩席分開，在 23:40 至 23:50 間啟動候選。
        if self.worker.config['family']!='binance':
            return None
        ids = [group['id'] for group in self.worker.groups]
        offset = ids.index(self.base['id'])*300/len(ids)
        return now+23*3600+40*60+offset+(300 if self.worker.worker_id=='B' else 0)

    def connected(self, group):
        # 重連後從新會話重新計算期限；候選在通過驗證前不能覆蓋現役時鐘。
        if self.active and self.active[0] is group['stats']:
            self.failed_session = None
            self.refresh_at = self.expires_at = self.next_refresh(time.time())
            self.reason = None
            self.wake.set()

    def priority(self, group, failures):
        # 開機及正常期限換線留有預算，故障復原優先。
        if time.time()<self.emergency_until or any(key(f) in self.worker.uncovered for f in self.base['feeds']):
            return 0
        if failures or self.failed_session or self.token or any(s.get('session') for s in group['stats'].values()):
            return 1
        if self.active and self.candidate:
            born = next(iter(self.active[0].values())).get('session_started_us',0)
            if born and time.time()-born/1e6>=23*3600+50*60:
                return 1
        return 2

    async def wait_quota(self, delay, group, priority, failures):
        # 雙席共同失效時喚醒低優先級的等待者，仍須通過硬上限及 429 冷卻。
        self.priority_changed.clear()
        if self.priority(group,failures)<priority:
            return
        try:
            await asyncio.wait_for(self.priority_changed.wait(),delay)
        except asyncio.TimeoutError:
            pass

    def suspect(self, session, depth=False):
        # 活躍線缺 Pong 不直接關閉，候選失聯則交給其獨立重試迴圈。
        if not self.active or next(iter(self.active[0].values()))['session']!=session:
            return False
        if depth:
            self.depth_session = session
        if not self.failed_session:
            self.failed_session = session
            self.reason = 'probe'
            self.refresh_at = time.time()
            self.wake.set()
        return True

    def recovered(self, session):
        # 只有原本標記的會話能撤銷心跳異常。
        if self.failed_session==session and self.depth_session!=session:
            self.failed_session = None
            self.reason = None
            self.refresh_at = self.expires_at
            self.wake.set()

    def ready(self, now):
        # 期限換線使用同席現役與候選的已落盤交集，無可用對照時另依復原證據判斷。
        from ...ops.ws_health import candidate_ready
        for feed in self.base['feeds']:
            state = self.candidate[0][key(feed)]
            other = self.active[0][key(feed)]
            written = self.worker.spool.written
            if not candidate_ready(feed,state,other,written,written,self.worker.options,now,self.opened):
                return False
        return True

    async def promote(self):
        # 相同來源 A/B 退役互斥，等待配額時若候選已重連則重新驗證。
        sessions = [s.get('session') for s in self.candidate[0].values()]
        if not await self.worker.schedule.call('switch_permit',self.base['id']):
            return False
        if any(not s['connected'] or not s['subscribed'] or s['session']!=expected
               for s,expected in zip(self.candidate[0].values(),sessions)):
            return False
        # 限額等待期間也可能斷鏈。最後一次驗證和切換之間不得讓出事件迴圈。
        for name,raw in self.candidate[0].items():
            if not raw.get('chain_ok',True):
                return False
            if name.endswith('/books') and not 0<raw.get('probe_snapshot',0)<raw.get('probe_join',0)<=self.worker.spool.written:
                return False
        old,self.active = self.active,self.candidate
        self.worker.stats.update(self.active[0])
        if hasattr(self.worker,'depth'):
            self.worker.depth.promoted(self.active[0])
        self.depth_session = None
        self.candidate = self.failed_session = None
        self.refresh_at = self.expires_at = self.next_refresh(self.opened)
        self.reason = None
        self.worker.event(self.base['feeds'][0],'ws_refreshed',group=self.base['id'])
        await self.close(old)
        return True

    async def refresh(self, now):
        # 健康線無例行重建。候選逾時只撤掉候選，故障或硬期限則錯峰重試。
        if self.candidate and self.scheduled_until:
            if self.reason is None:
                await self.close(self.candidate)
                self.candidate = None
            elif now>=self.scheduled_until:
                await self.close(self.candidate)
                self.candidate = None
                self.refresh_at = now+30
                self.worker.event(self.base['feeds'][0],'ws_refresh_timeout',group=self.base['id'])
            elif self.ready(now):
                await self.promote()
            if not self.candidate:
                self.scheduled_until = 0
        elif self.refresh_at is not None and now>=self.refresh_at:
            # 接手席已通過覆蓋驗證時延後例行換線，故障修復及硬期限仍優先。
            born = next(iter(self.active[0].values())).get('session_started_us',0)/1e6
            limit = born+23*3600+50*60
            if not self.failed_session and now<min(limit,getattr(self.worker,'handover_until',0)):
                self.refresh_at = min(limit,now+30)
                return
            self.reason = 'probe' if self.failed_session else 'expiry'
            self.opened = now
            self.candidate = self.start()
            self.scheduled_until = now+self.worker.options['candidate_timeout']

    def start(self):
        # 為此連線獨立配置狀態，以免候選重連清除現役 session。
        # 回傳這條線的狀態與收訊任務，讓候選和現役可以同時被觀察。
        stats = {key(f): dict(connected=False, subscribed=False, received=0, session='', last_data_us=None)
                 for f in self.base['feeds']}
        group = dict(self.base, stats=stats)
        return stats, asyncio.create_task(self.worker.stream(group))

    def status(self):
        # 控制通道按世代回報候選收訊；舊指令不能停止新的現役連線。
        # 回報 token、候選來源狀態及已完成的操作，讓健康檢查器對應到正確的換線請求。
        return dict(token=self.token,feeds=self.candidate[0] if self.candidate else {},completed=self.completed,
                    active=bool(self.active and any(s['connected'] for s in self.active[0].values())),
                    candidate=bool(self.candidate and any(s['connected'] for s in self.candidate[0].values())),
                    last_disconnect=self.last_error,suspect=self.failed_session,refresh_at=self.refresh_at,metrics=dict(self.metrics))

    async def close(self, line):
        # 取消網路接收並等候連線關閉，已收訊資料仍由 spool 交付。
        # 只回收傳入的那條線，其他群組仍由各自的非同步任務接收行情。
        if line:
            line[1].cancel()
            await asyncio.gather(line[1], return_exceptions=True)

    async def apply(self):
        # 健康檢查器失聯時讓逾期候選退出；現役斷線由自己的 stream 立即重連。
        # 依指令建立、撤回或採用候選連線，操作前先核對所指的會話。
        cmd = self.order
        if not cmd and not self.token and hasattr(self.worker,'groups'):
            await self.refresh(time.time())
            return
        if self.scheduled_until:
            await self.close(self.candidate)
            self.candidate = None
            self.scheduled_until = 0
        if not cmd or cmd.get('expires', 0) <= time.time() or cmd.get('action') == 'cancel':
            await self.close(self.candidate)
            self.candidate = self.token = None
            return
        if self.completed == cmd['token']:
            return
        active = next(iter(self.active[0].values()))
        if active['session'] != cmd['old_session']:
            await self.close(self.candidate)
            self.candidate = self.token = None
            return
        if cmd['action'] == 'open' and self.token != cmd['token']:
            await self.close(self.candidate)
            self.opened = time.time()
            self.candidate = self.start()
            self.token = cmd['token']
        if cmd['action'] == 'promote' and self.token == cmd['token'] and self.candidate:
            if not all(s['connected'] and s['subscribed'] and s['session'] == cmd['new_session']
                       for s in self.candidate[0].values()):
                return
            if await self.promote():
                self.completed,self.token = self.token,None

    def command(self,order):
        # 只有控制意圖改變才喚醒群組，健康線可一直等待網路事件。
        # 喚醒後由群組在自己的事件迴圈中套用命令，以免控制通道直接拆線。
        if order != self.order:
            self.order = order
            self.wake.set()

    async def run(self):
        # 等待指令、實際收訊任務退出或候選到期；所有群組共用控制通道。
        # 結束時一併關閉現役與候選，避免停止後仍有背景行情寫入。
        self.active = self.start()
        self.worker.stats.update(self.active[0])
        try:
            while not self.worker.stop.is_set():
                self.wake.clear()
                await self.apply()
                lines = [line[1] for line in (self.active,self.candidate) if line]
                changed = asyncio.create_task(self.wake.wait())
                if self.scheduled_until:
                    timeout = 1
                elif self.order and self.candidate:
                    timeout = min(2,max(0,self.order['expires']-time.time()))
                else:
                    timeout = max(0,self.refresh_at-time.time()) if self.refresh_at and not self.order else None
                try:
                    done,_ = await asyncio.wait([changed,*lines],timeout=timeout,return_when=asyncio.FIRST_COMPLETED)
                    for task in done:
                        task.result()
                finally:
                    changed.cancel()
                    await asyncio.gather(changed,return_exceptions=True)
        finally:
            await asyncio.gather(self.close(self.active),self.close(self.candidate))
