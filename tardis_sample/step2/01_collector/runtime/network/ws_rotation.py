"""各席位依健康探針的決策管理現役及候選 WebSocket。"""
import asyncio
import time
from common.protocol import FAMILIES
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
        self.completed = None
        self.scheduled_until = 0
        self.refresh_at = 0

    def next_refresh(self, now):
        # 兩席相隔約半個週期，各組均勻分布，重啟後仍沿用不同的時間槽。
        groups = [group['id'] for group in self.worker.groups]
        spacing = 600 / len(groups)
        # 各交易所的第一組也分散起連時間，避免同一台主機整點一起握手。
        phase = tuple(FAMILIES).index(self.worker.config['family']) * 1.1
        offset = groups.index(self.base['id']) * spacing + phase
        if self.worker.worker_id == 'B':
            offset += (len(groups)//2 + .5) * spacing
        return now + 600 - (now - offset) % 600

    def ready(self, now):
        # 常態來源確認本次會話的首筆已落盤，清算等稀疏來源則核對訂閱及近期心跳。
        from ...ops.ws_health import silence
        for feed in self.base['feeds']:
            state = self.candidate[0][key(feed)]
            if not state['connected'] or not state['subscribed']:
                return False
            limit = silence(self.worker.config,feed)
            if limit is None:
                if not state.get('last_control_us') or not 0<=now-state['last_control_us']/1e6<=60:
                    return False
            elif (not 0 < state.get('first_delivery',0) <= self.worker.spool.written or
                  now - (state.get('last_data_us') or 0)/1e6 > limit):
                return False
        return True

    async def refresh(self, now):
        # 到期只開候選，驗證逾期保留現役；每條線獨立等待其下一個時槽。
        if not self.refresh_at:
            self.refresh_at = self.next_refresh(now)
        if self.candidate and self.scheduled_until:
            if self.ready(now):
                old,self.active = self.active,self.candidate
                self.worker.stats.update(self.active[0])
                self.candidate = None
                self.worker.event(self.base['feeds'][0],'ws_refreshed',group=self.base['id'])
                await self.close(old)
            elif now >= self.scheduled_until:
                await self.close(self.candidate)
                self.candidate = None
                self.worker.event(self.base['feeds'][0],'ws_refresh_timeout',group=self.base['id'])
            if not self.candidate:
                self.scheduled_until = 0
        elif now >= self.refresh_at:
            self.refresh_at = self.next_refresh(now+0.1)
            self.candidate = self.start()
            self.scheduled_until = now + self.worker.options['candidate_timeout']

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
        return dict(token=self.token, feeds=self.candidate[0] if self.candidate else {}, completed=self.completed)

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
            self.candidate = self.start()
            self.token = cmd['token']
        if cmd['action'] == 'promote' and self.token == cmd['token'] and self.candidate:
            if not all(s['connected'] and s['subscribed'] and s['session'] == cmd['new_session']
                       for s in self.candidate[0].values()):
                return
            old, self.active = self.active, self.candidate
            self.worker.stats.update(self.active[0])
            self.completed, self.token, self.candidate = self.token, None, None
            await self.close(old)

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
                    timeout = max(0,self.order['expires']-time.time())
                else:
                    timeout = max(1,self.refresh_at-time.time()) if self.refresh_at else None
                try:
                    done,_ = await asyncio.wait([changed,*lines],timeout=timeout,return_when=asyncio.FIRST_COMPLETED)
                    for task in done:
                        task.result()
                finally:
                    changed.cancel()
                    await asyncio.gather(changed,return_exceptions=True)
        finally:
            await asyncio.gather(self.close(self.active),self.close(self.candidate))
