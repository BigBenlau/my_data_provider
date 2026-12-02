"""固定 A/B 獨立收集；短分段在兩個 worker 之外做跨副本合併。"""
import asyncio
from copy import deepcopy
from contextlib import contextmanager
import fcntl
import json
from pathlib import Path
import signal
import time

from common import LOG
from .leadership import read, publish
from .network.capture_probe import apply_order
from .redundancy import group_config, identity
from .supervisor import new_run_id
from .worker import Worker
from ..storage.segments.worker import resume_watermark, seal_worker
from ..storage.archive.channels import directory


@contextmanager
def exclusive(path, wait=False, shared=False):
    # 單次角色互斥只保護該角色，收數、讀檔及合併使用不同的鎖。
    with path.open('a') as lock:
        mode = fcntl.LOCK_SH if shared else fcntl.LOCK_EX
        fcntl.flock(lock, mode | (0 if wait else fcntl.LOCK_NB))
        yield


def initialize_run(root, config, image):
    # 兩個固定席位共用同一份設定與 run ID，啟動競爭不會覆寫 manifest。
    directory(root/'_state')
    expected = identity(config,image)
    with exclusive(root/'_state'/'capture-init.lock',wait=True):
        path = root/'manifest.json'
        if path.exists():
            value = json.loads(path.read_text())
            if value.get('capture_mode') != 'sealed_workers' or value.get('identity') != expected:
                raise ValueError('incompatible capture run; select a new output directory')
            if value['status'] != 'running':
                raise ValueError('capture run finalized; select a new output directory')
        else:
            publish(path,dict(schema_version=3,archive_layout_version=1,capture_mode='sealed_workers',
                              dedup_rule_version=2,run_id=new_run_id(),started_us=time.time_ns()//1000,
                              config=config,identity=expected,status='running',outputs=['raw_jsonl']))
        publish(root/'_state'/'config.json',config)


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
        while True:
            try:
                decision = await asyncio.to_thread(read,self.root/'_state'/'ws-health.json')
                trial = decision.get('trial') or {}
                apply_order(self,trial if trial.get('expires',0)>time.time() else {})
            except (ValueError,AttributeError,OSError):
                apply_order(self,{})
                LOG.exception('event=ws_health_decision_unreadable worker=%s',self.worker_id)
            status = deepcopy(self.status())
            try:
                await asyncio.to_thread(publish,self.folder/'health.json',status)
            except OSError:
                LOG.exception('event=worker_health_unwritable worker=%s',self.worker_id)
            await asyncio.sleep(self.options['heartbeat_seconds'])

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
        stop_info = dict(run_id=self.run_id)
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
    config = group_config(args.exchange,args.config)
    directory(root/'_state')
    folder = root/'workers'/args.slot
    directory(folder)
    with exclusive(root/'.collector.lock',shared=True), exclusive(folder/'capture.lock'):
        initialize_run(root,config,args.image)
        with exclusive(root/'_state'/'capture-init.lock',wait=True):
            worker = Capture(root,config,args.slot,args.image)
        worker.folder, worker.seal_lock = folder, asyncio.Lock()
        worker.run_id = json.loads((root/'manifest.json').read_bytes())['run_id']
        try:
            worker.published_boundary = resume_watermark(worker.spool,folder,args.slot,worker.run_id)
        except Exception:
            worker.spool.close()
            worker.spool.close_database()
            worker.schedule.close()
            raise
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT,signal.SIGTERM):
            loop.add_signal_handler(sig,worker.stop.set)
        timer = loop.call_later(args.duration,worker.stop.set) if args.duration else None
        try:
            await worker.execute()
        finally:
            if timer:
                timer.cancel()
            for sig in (signal.SIGINT,signal.SIGTERM):
                loop.remove_signal_handler(sig)
    return 0
