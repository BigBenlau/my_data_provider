"""固定 A/B 獨立收集；短分段在兩個 worker 之外做跨副本合併。"""
import asyncio
from copy import deepcopy
import json
from pathlib import Path
import signal
import sqlite3
import time

from common import LOG
from .state import exclusive, initialize_run, read, publish
from .network.capture_probe import apply_order
from .redundancy import group_config
from .worker import Worker
from ..storage.segments.worker import resume_watermark, seal_worker
from ..storage.archive.channels import directory


class Capture(Worker):
    async def sender(self):
        # 固定時間邊界封段；等待邊界當下已排入的記錄完成寫盤。
        interval = self.options['segment_seconds']
        previous = int(time.time()//interval)*interval
        while True:
            await asyncio.sleep(.25)
            boundary = int(time.time()//interval)*interval
            if boundary > previous:
                await self.seal(boundary)
                previous = boundary
            elif self.spool.bytes >= self.options['spool_max_bytes']//2 and self.spool.written > self.spool.ack:
                async with self.seal_lock:
                    await self.seal_prefix(self.spool.written,self.published_boundary)

    async def control_sender(self):
        # 將行情及真實持久寫入進度交給獨立檢查器；收數無需等它回覆。
        from ..ops.ws_health import worker_state,feed_snapshot
        from ..ops.status import observe
        previous = await asyncio.to_thread(worker_state,self.root,self.worker_id)
        peer = 'A' if self.worker_id=='B' else 'B'
        while True:
            tick = time.monotonic()
            try:
                decision = await asyncio.to_thread(read,self.root/'_state'/'ws-health.json')
                hint = await asyncio.to_thread(read,self.root/'_state/handover.json')
                self.handover_until = hint.get('until',0) if hint.get('cohort')==self.cohort_id else 0
                trial = decision.get('trial') or {}
                apply_order(self,trial if trial.get('expires',0)>time.time() else {})
            except (ValueError,AttributeError,OSError):
                apply_order(self,{})
                LOG.exception('event=ws_health_decision_unreadable worker=%s',self.worker_id)
            for line in self.lines.values():
                for current in (line.active,line.candidate):
                    if current:
                        latest = max((v.get('last_data_us') or 0 for v in current[0].values()),default=0)
                        for raw in current[0].values():
                            raw['last_activity_us'] = max(latest,raw.get('last_activity_us',0))
            for name,value in self.stats.items():
                old = previous.get('feeds',{}).get(name,{})
                saved = self.spool.commits.get(name,{}).get(value.get('session'))
                if saved and saved[0]<=self.spool.written:
                    seq,received,at = saved
                    value.update(durable=seq,durable_us=received,disk_confirmed_us=at,disk_lag_ms=(at-received)/1000)
                receipt = feed_snapshot(value,old,self.spool.written)
                value.update(durable=receipt['durable'],durable_us=receipt['durable_us'],
                             seq=receipt['seq'],data_us=receipt['data_us'])
            status = deepcopy(self.status())
            other = await asyncio.to_thread(worker_state,self.root,peer)
            try:
                status.update(await asyncio.wait_for(self.schedule.call('telemetry'),.75))
            except (asyncio.TimeoutError,sqlite3.Error) as exc:
                status['telemetry_error'] = str(exc) or 'schedule telemetry overdue'
            self.depth.update_recovery(status.get('snapshots',{}))
            status['depth'] = deepcopy(self.depth.summary)
            observe(self,status,other,previous)
            previous = status
            try:
                await asyncio.to_thread(publish,self.folder/'health.json',status)
            except OSError:
                LOG.exception('event=worker_health_unwritable worker=%s',self.worker_id)
            await asyncio.sleep(max(.05,tick+self.options['heartbeat_seconds']-time.monotonic()))

    async def finish(self, sender):
        # 先等正在進行的封段結束，再發布最後一段；關閉後不等待合併器。
        try:
            async with self.seal_lock:
                sender.cancel()
                await asyncio.gather(sender,return_exceptions=True)
            await self.seal(time.time(),True)
        finally:
            try:
                await asyncio.to_thread(self.spool.close)
            finally:
                self.schedule.close()
                self.spool.close_database()

    async def seal_prefix(self, target, boundary, stopped=False):
        # 可提前釋放已落盤的資料；尚未涵蓋整個時間窗時保留上一個完成邊界。
        boundary = max(boundary,self.published_boundary)
        stop_info = dict(run_id=self.run_id,cohort_id=self.cohort_id)
        if stopped:
            stop_info['capture_end_us_exclusive'] = self.capture_end_us_exclusive
        await asyncio.to_thread(seal_worker,self.spool,self.folder,self.worker_id,target,boundary,stopped,**stop_info)
        self.published_boundary = boundary

    async def seal(self, boundary, stopped=False):
        # 關機與定期封段互斥；進入此區的磁碟操作必須完整結束。
        async with self.seal_lock:
            target = self.spool.seq
            while self.spool.written < target:
                if self.spool.error:
                    raise self.spool.error
                if self.spool.bytes >= self.options['spool_max_bytes']//2 and self.spool.written > self.spool.ack:
                    await self.seal_prefix(min(self.spool.written,target),self.published_boundary)
                await asyncio.sleep(.025)
            await self.seal_prefix(target,boundary,stopped)


async def capture(args):
    # 每個席位可獨立重新啟動；同時啟動兩個同名席位會在寫入前拒絕。
    root = Path(args.output).resolve()
    if read(root/'manifest.json').get('continuous'):
        raise ValueError('capture requires a worker directory, not the continuous archive')
    config = group_config(args.exchange,args.config)
    directory(root/'_state')
    folder = root/'workers'/args.slot
    directory(folder)
    with exclusive(root/'.collector.lock',shared=True), exclusive(folder/'capture.lock'):
        initialize_run(root,config)
        with exclusive(root/'_state'/'capture-init.lock',wait=True):
            worker = Capture(root,config,args.slot)
        worker.folder, worker.seal_lock = folder, asyncio.Lock()
        worker.run_id = json.loads((root/'manifest.json').read_bytes())['run_id']
        try:
            worker.published_boundary = resume_watermark(worker.spool,folder,args.slot,worker.run_id,worker.cohort_id)
        except Exception:
            worker.spool.close()
            worker.spool.close_database()
            worker.schedule.close()
            raise
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT,signal.SIGTERM):
            loop.add_signal_handler(sig,worker.stop.set)
        try:
            await worker.execute()
        finally:
            for sig in (signal.SIGINT,signal.SIGTERM):
                loop.remove_signal_handler(sig)
    return 0
