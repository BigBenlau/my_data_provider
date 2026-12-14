#!/usr/bin/env python3
"""固定 A/B 原生行情採集。直接執行會以 Docker Compose 啟動完整配置。"""
import argparse
import asyncio
import json
from pathlib import Path
import sqlite3
import subprocess
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    __package__ = Path(__file__).resolve().parent.name

from common import configure_logging
from common.protocol import FAMILIES


def selection(parser):
    # 一般部署採用 settings.json 全部市場及基礎幣，兩個參數只供明確縮小範圍。
    parser.add_argument('--config', type=Path)
    parser.add_argument('--markets', nargs='+', metavar='MARKET')
    parser.add_argument('--symbols', nargs='+', metavar='TOKEN')


def command_parser():
    # 主機負責啟動與交接，容器負責收集、合併與離線回收。
    from .storage.archive.cli import add_merge
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    start = commands.add_parser('start', help='以 Compose 啟動整批採集')
    selection(start)
    start.add_argument('--output', type=Path, help='指定新批次或接續相同版本的既有批次')
    rotate = commands.add_parser('rotate', help='檢查是否到期，推進批次交接及工作庫回收')
    rotate.add_argument('--from', dest='previous', type=Path, help='立即交接指定的既有五家固定 A/B 批次')
    rotate.add_argument('--retry-empty', action='store_true', help='修正版首次交接時隔離未落盤的失敗候選，須指定 --from')
    rotate.add_argument('--upgrade-overlap',action='store_true',help='從正在交接的兩批升級')
    rotate.add_argument('--fresh-archive',choices=['binance'],help='舊 Binance 全部保留，獨立起算新歸檔')
    rotate.add_argument('--dry-run',action='store_true',help='只預檢交接中升級，不建置或變更部署')
    rotate.add_argument('--hours', type=int, default=24, help='每批採集的小時數，預設 24')
    reclaim = commands.add_parser('reclaim', help='驗證已結案交易所的歸檔，回收該批工作庫')
    reclaim.add_argument('--input', required=True, type=Path)
    plan = commands.add_parser('plan', help='離線列出完整有效訂閱與連線組數')
    selection(plan)
    worker = commands.add_parser('capture', help='容器內的一個固定採集席位')
    worker.add_argument('--exchange', required=True, choices=sorted(FAMILIES))
    worker.add_argument('--slot', required=True, choices=['A','B'])
    worker.add_argument('--output', required=True, type=Path)
    worker.add_argument('--config', type=Path)
    inspect = commands.add_parser('status',help='唯讀查詢目前 A/B、配額、Docker 及正式歸檔')
    inspect.add_argument('--exchange',choices=sorted(FAMILIES))
    inspect.add_argument('--watch',type=int,metavar='SECONDS')
    inspect.add_argument('--json',action='store_true')
    add_merge(commands)
    return parser


def main(argv=None):
    # 不指定子命令時啟動完整採集；交接等待、失敗及回收結果以 JSON 回報。
    from .storage.archive.cli import run_merge
    args = list(sys.argv[1:] if argv is None else argv)
    if not args or args[0].startswith('-') and args[0] not in ('--help', '-h'):
        args.insert(0, 'start')
    parser = command_parser()
    args = parser.parse_args(args)
    configure_logging()
    if args.command == 'merge-once':
        return run_merge(args, parser)
    if args.command == 'capture':
        from .runtime.capture import capture
        return asyncio.run(capture(args))
    try:
        if args.command=='status':
            from .ops.status import status
            return status(args)
        if args.command in ('rotate','reclaim'):
            if args.command=='rotate':
                from .deploy.controller import rotate
                if args.upgrade_overlap or args.fresh_archive or args.dry_run:
                    if not (args.upgrade_overlap and args.fresh_archive) or args.previous or args.retry_empty:
                        parser.error('use --upgrade-overlap --fresh-archive binance [--dry-run] without --from or --retry-empty')
                    from .deploy.upgrade import upgrade
                    from .runtime.redundancy import COLLECTOR_ROOT
                    result = upgrade(COLLECTOR_ROOT/'output/raw',args.dry_run)
                else:
                    result = rotate(args.previous,args.hours,args.retry_empty)
            else:
                from .storage.archive.reclaim import reclaim
                result = reclaim(args.input)
            print(json.dumps(result,ensure_ascii=False),flush=True)
            return int(bool(result.get('errors')))
        from .deploy.launch import prepare, start_stack
        settings, plans = prepare(args)
        if args.command == 'start':
            return start_stack(settings, plans, args.output, filtered=bool(args.markets or args.symbols))
        print(json.dumps(plans, indent=2, ensure_ascii=False))
    except (OSError, EOFError, ValueError, KeyError, sqlite3.Error, RuntimeError, subprocess.CalledProcessError) as exc:
        parser.exit(1, f'{exc}\n')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
