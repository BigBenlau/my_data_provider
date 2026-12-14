"""離線模擬各連線的收訊佇列、正式解碼路由與 SQLite 落盤，不連外或更改樣本。"""
import argparse
import asyncio
from collections import defaultdict
import gzip
import hashlib
from importlib import import_module
import json
import os
from pathlib import Path
import resource
import sys
import tempfile
import time
from types import SimpleNamespace

import aiohttp

sys.path.insert(0,os.environ.get('STEP2_BENCH_CODE',str(Path(__file__).resolve().parents[1])))
runtime = import_module('01_collector.runtime.worker')
redundancy = import_module('01_collector.runtime.redundancy')


def groups(config, mode):
    # 基準與密集方案只交換隔離策略，其他路由、原文及持久化路徑相同。
    cls = runtime.adapter('binance')
    original = cls.isolated_assets
    try:
        if mode=='dense':
            cls.isolated_assets = {}
        if mode=='previous':
            cls.isolated_assets = {(f['exchange'],f['channel']):('BTC','ETH') for f in redundancy.configured_feeds(config)}
        return redundancy.feed_groups(config)
    finally:
        cls.isolated_assets = original


async def receiver(worker, group, queue, samples):
    # 每組一個讀取者，取樣排程延遲。每 128 幀讓出事件迴圈。
    n = 0
    while (item:=await queue.get()) is not None:
        due,raw = item
        msg = SimpleNamespace(type=aiohttp.WSMsgType.TEXT,data=raw)
        if worker.message(msg,group,'offline',group['id'])!=1:
            raise ValueError('unexpected message type')
        n += 1
        if n%32==0:
            samples.append((time.monotonic()-due)*1000)
        if n%128==0:
            await asyncio.sleep(0)


def signatures(records):
    # 逐來源核對原始字串與順序，不把不同連線之間的排程差異當成缺失。
    hashes = defaultdict(hashlib.sha256)
    for row in records:
        if row['kind']=='ws':
            hashes[runtime.key(row)].update(row['raw'].encode()+b'\n')
    return {k:v.hexdigest() for k,v in hashes.items()}


def disk_size(root):
    # 取樣可見的 SQLite 主檔、共享記憶體和 WAL 大小，包含未經確認的原文。
    size = 0
    for p in root.iterdir():
        try:
            if p.is_file():
                size += p.stat().st_size
        except FileNotFoundError:
            continue
    return size


async def exercise(worker, groups, file, speed):
    # 依原始接收時間分派，輸入按小批讀取，避免把三分鐘原文全部載入記憶體。
    samples,queues = [],[asyncio.Queue(32768) for g in groups]
    table = {runtime.key(f):q for q,g in zip(queues,groups) for f in g['feeds']}
    tasks = [asyncio.create_task(receiver(worker,g,q,samples)) for g,q in zip(groups,queues)]
    clock = time.monotonic()
    first = None
    total = peak = disk = 0
    with gzip.open(file,'rt') as stream:
        for line in stream:
            row = json.loads(line)
            if row['kind']!='ws':
                continue
            stamp = row['local_timestamp']
            first = first or stamp
            due = clock+(stamp-first)/1e6/speed
            if due-time.monotonic()>.002:
                await asyncio.sleep(due-time.monotonic())
            queue = table[runtime.key(row)]
            await queue.put((due,row['raw']))
            peak = max(peak,queue.qsize())
            total += 1
            if total%2048==0:
                disk = max(disk,disk_size(worker.spool.root))
            if total%128==0:
                await asyncio.sleep(0)
    for queue in queues:
        await queue.put(None)
    await asyncio.gather(*tasks)
    worker.spool.close()
    return total,peak,max(disk,disk_size(worker.spool.root)),round(sorted(samples)[int(.99*len(samples))],2)


def main():
    # 每個方案獨立程序，計時不包含最後的完整摘要重讀。
    parser = argparse.ArgumentParser()
    parser.add_argument('archive',type=Path)
    parser.add_argument('mode',choices=['previous','planned','dense'])
    parser.add_argument('speed',type=float)
    args = parser.parse_args()
    cfg = redundancy.group_config('binance')
    selected = groups(cfg,args.mode)
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        cfg['proxy'] = None
        worker = runtime.Worker(root,cfg,'A')
        cpu,clock = time.process_time(),time.monotonic()
        try:
            n,peak,disk,lag = asyncio.run(exercise(worker,selected,args.archive,args.speed))
            elapsed,cost = time.monotonic()-clock,time.process_time()-cpu
            rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/(1024**2 if sys.platform=='darwin' else 1024)
            with gzip.open(args.archive,'rt') as stream:
                expected = signatures(map(json.loads,stream))
            rows = worker.spool.db.execute('SELECT * FROM items ORDER BY 1')
            actual = signatures(json.loads(row[1]) for row in rows)
            print(json.dumps(dict(mode=args.mode,groups=len(selected),speed=args.speed,events=n,
                                  seconds=round(elapsed,2),events_s=round(n/elapsed),cpu_seconds=round(cost,2),
                                  rss_mib=round(rss,1),queue_peak=peak,spool_peak=worker.spool.high_water,
                                  p99_ms=lag,matching=expected==actual,work_bytes_peak=disk,
                                  source_sha256=actual)))
            if expected!=actual:
                raise ValueError('event mismatch')
        finally:
            worker.schedule.close()
            worker.spool.close_database()


if __name__=='__main__':
    main()
