"""固定 A/B 及每日歸檔的命令列入口。"""
import argparse
import json
from pathlib import Path
import time

from common import LOG


def buffer_seconds(value):
    # 參數與程式入口都檢查 3–5 分鐘，避免錯誤設定提早回收。
    seconds = int(value)
    if not 180 <= seconds <= 300:
        raise argparse.ArgumentTypeError('expected 180..300 seconds')
    return seconds


def add_merge(commands):
    # 合併時一律歸檔；單輪、常駐與停收後結案共用同一寫入路徑。
    cmd = commands.add_parser('merge-once', help='合併封段並驗證每日混合歸檔')
    cmd.add_argument('--input', required=True, type=Path)
    cmd.add_argument('--buffer-seconds', type=buffer_seconds, default=300)
    mode = cmd.add_mutually_exclusive_group()
    mode.add_argument('--follow', action='store_true')
    mode.add_argument('--finalize', action='store_true')
    cmd.add_argument('--interval', type=int, default=30)


def drain(args):
    # 每輪有上限，積壓超過一輪時立即接續，追上進度後才休眠。
    from ..segments.merge import merge_once
    groups = segments = cleaned = 0
    while True:
        result = merge_once(args.input,args.buffer_seconds)
        groups += result.get('groups',0)
        segments += result.get('segments',0)
        cleaned += result.get('cleaned',0)
        if not result.get('more_ready') and max(result.get('groups',0),result.get('segments',0)) < 64:
            break
    if args.finalize:
        result = merge_once(args.input,args.buffer_seconds,finalize=True)
        groups += result.get('groups',0)
        segments += result.get('segments',0)
        cleaned += result.get('cleaned',0)
    result.update(segments=segments,groups=groups,cleaned=cleaned)
    print(json.dumps(result),flush=True)
    return result


def run_merge(args, parser):
    # 常駐模式自動重試，結案或單次檢查用退出碼回報失敗。
    follow = args.follow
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
