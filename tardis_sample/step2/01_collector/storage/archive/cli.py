"""固定 A/B 及每日歸檔的命令列入口。"""
import argparse
import asyncio
import json
from pathlib import Path
import time

from common import LOG
from common.protocol import FAMILIES
from ...runtime.capture import capture
from ..segments.merge import merge_once
from .channels import archive_run


def buffer_seconds(value):
    # 參數與程式入口都檢查 3–5 分鐘，避免錯誤設定提早回收。
    seconds = int(value)
    if not 180 <= seconds <= 300:
        raise argparse.ArgumentTypeError('expected 180..300 seconds')
    return seconds


def add_commands(commands):
    # 相同的五家交易所都可選 A/B 分段、合併，或轉存既有第三版批次。
    worker = commands.add_parser('capture', help='Capture independent sealed worker segments')
    worker.add_argument('--exchange', required=True, choices=sorted(FAMILIES))
    worker.add_argument('--slot', required=True, choices=['A','B'])
    worker.add_argument('--output', required=True, type=Path)
    worker.add_argument('--config')
    worker.add_argument('--image', default='market-collector:local')
    worker.add_argument('--duration', type=float)
    for name, help_text in [('merge-once','Merge sealed A/B inputs and verify the channel archive'),
                            ('archive','Archive sealed segments of an existing v3 run')]:
        cmd = commands.add_parser(name, help=help_text)
        cmd.add_argument('--input', required=True, type=Path)
        cmd.add_argument('--buffer-seconds', type=buffer_seconds, default=300)
        if name == 'merge-once':
            mode = cmd.add_mutually_exclusive_group()
            mode.add_argument('--follow',action='store_true')
            mode.add_argument('--finalize',action='store_true',help='Finalize run after both slots stop and verification finishes')
            cmd.add_argument('--interval',type=int,default=600)


def drain(args):
    # 每輪有上限，積壓超過一輪時立即接續，追上進度後才休眠。
    operation = merge_once if args.command == 'merge-once' else archive_run
    groups = segments = cleaned = 0
    while True:
        result = operation(args.input,args.buffer_seconds)
        groups += result.get('groups',0)
        segments += result.get('segments',0)
        cleaned += result.get('cleaned',0)
        if max(result.get('groups',0),result.get('segments',0)) < 64:
            break
    if getattr(args,'finalize',False):
        merge_once(args.input,args.buffer_seconds,finalize=True)
    result.update(segments=segments)
    if args.command == 'merge-once':
        result.update(groups=groups,cleaned=cleaned)
    print(json.dumps(result),flush=True)
    return result


def execute(args, parser):
    # 常駐程序允許掛載或 worker 恢復後重試；單次排程把錯誤退出碼交給監控。
    if args.command == 'capture':
        if args.duration is not None and args.duration <= 0:
            parser.error('duration must be positive')
        return asyncio.run(capture(args))
    follow = getattr(args, 'follow', False)
    if follow and args.interval <= 0:
        parser.error('interval must be positive')
    retry = 5
    while True:
        try:
            result = drain(args)
            retry = 5
            catching_up = result.get('waiting_for') or result.get('index_maintenance',{}).get('backlog')
            delay = min(args.interval,retry) if follow and catching_up else getattr(args,'interval',0)
        except Exception:
            LOG.exception('event=archive_job_failed input=%s action=retain_sources', args.input)
            if not follow:
                return 1
            delay = min(args.interval,retry)
            retry = min(60,retry*2)
        if not follow:
            return 0
        time.sleep(delay)
