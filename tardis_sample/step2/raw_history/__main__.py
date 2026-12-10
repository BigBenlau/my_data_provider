"""盤點第 01 階段原文，將同交易所的一批或多批歷史資料合成 02 可直接重播的獨立目錄。"""
import argparse
import json
from pathlib import Path
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    __spec__ = None
    __package__ = 'raw_history'

from common import LOG, configure_logging
from common.protocol import FAMILIES
from .lib.inventory import READ_ERRORS, display, relative, scan
from .lib.output import build, destination, groups
from .lib.report import save, summarize
from .lib.sources import select


def parser():
    # 盤點不建立輸出。轉檔明確指定每一份輸入，避免自動選到測試批、備份或工作檔。
    cli = argparse.ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(dest='action', required=True)
    inventory = commands.add_parser('scan', help='唯讀列出實體歸檔、原文、批次別名及未確認資料')
    inventory.add_argument('--root', type=Path, default=Path('01_collector/output/raw'))
    inventory.add_argument('--verify', action='store_true', help='逐筆核對原文、序號及已有摘要，耗時較長')
    inventory.add_argument('--edges', action='store_true', help='抽查首尾封段的接收時間及每路來源')
    inventory.add_argument('--report', action='store_true', help='另存 raw_history/output/inventory-*.json.gz')
    inventory.add_argument('--json', action='store_true')
    join = commands.add_parser('build', help='轉換或合併同一家交易所的完整已確認原文')
    join.add_argument('--exchange', choices=sorted(FAMILIES), required=True)
    join.add_argument('--input', type=Path, nargs='+', required=True, help='批次父目錄或單家交易所目錄')
    join.add_argument('--output', type=Path, required=True, help='供 02 使用的新交易所目錄，必須不存在')
    join.add_argument('--verified-prefix', action='store_true', help='允許未結案的舊目錄只轉已完成驗證的歸檔前綴')
    join.add_argument('--dry-run', action='store_true', help='只列出輸入、上限和目的地，不轉檔')
    from .publish.command import arguments
    arguments(commands)
    from .audit.depth import arguments as depth_arguments
    depth_arguments(commands)
    return cli


def main():
    # 一般訊息送 stderr，JSON 可單獨存檔。轉換失敗不留下可被 02 誤讀的成品。
    args = parser().parse_args()
    configure_logging()
    if args.action == 'coverage':
        from .audit.depth import coverage_counts
        print(json.dumps(coverage_counts(args), ensure_ascii=False, indent=2))
        return 0
    if args.action == 'consolidate':
        from .publish.command import run
        return run(args)
    if args.action == 'depth-gaps':
        from .audit.depth import run
        return run(args)
    if args.action == 'scan':
        entries = scan(args.root, args.verify, args.edges)
        report = summarize(args.root, entries)
        if args.report:
            print('盤點報告', save(report), file=sys.stderr)
        if args.json:
            print(json.dumps(report, ensure_ascii=False, indent=2))
        else:
            print('正式批次', report['active'] or '?', '交接任務', report['rotating'],
                  '剩餘空間', round(report['free_bytes']/1024**3, 1), 'GiB')
            for info in entries:
                display(info)
            for pair in report['boundaries']:
                diff = pair['distance_us']/1e6
                print(pair['exchange'], pair['left'], '→', pair['right'], '首末接收時間差', f'{diff:+.6f}s')
            print('合計', len(entries), '份目錄，其中不可用', sum(r['result'] == 'unavailable' for r in entries))
        return int(not entries or args.verify and any(r['result'] == 'unavailable' for r in entries))
    sources = select(args.input, args.exchange, args.verified_prefix)
    result = dict(output=relative(args.output), inputs=[s.info for s in sources])
    if args.dry_run:
        destination(sources, args.output)
        result.update(status='preview', periods=[[s.info['path'] for s in g] for g in groups(sources)])
    else:
        report = build(sources, args.output)
        result.update(status='published', counts=report['counts'])
        result.update({key:report[key] for key in ('periods','run_id') if key in report})
        result['inputs'] = [s['path'] for s in report['inputs']]
        result['boundaries'] = [{k:v for k,v in b.items() if k != 'feed_distance_us'} for b in report['boundaries']]
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == '__main__':
    try:
        sys.exit(main())
    except READ_ERRORS as exc:
        LOG.error('event=history_failed error=%s', exc)
        sys.exit(1)
