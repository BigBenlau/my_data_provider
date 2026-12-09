"""獨立檢查歷史接收斷點，不改採集狀態、原檔或 02 輸出。從 step2 目錄執行。"""
import argparse
from contextlib import closing
from datetime import datetime, timezone
import gzip
import json
from pathlib import Path
import sqlite3
import sys
import tempfile

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    __spec__ = None
    __package__ = 'raw_history.audit'

from common import LOG, STEP2_ROOT, configure_logging
from common.protocol import FAMILIES
from ..lib.inventory import READ_ERRORS, relative
from .check import audit
from .evidence import init_trades


def arguments():
    # 只比較清單不讀行情。全讀必須明確指定，防止誤掃數十億筆。
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument('--inventory', type=Path, required=True, help='scan --edges --report 所產生的報告')
    cli.add_argument('--exchange', nargs='+', choices=sorted(FAMILIES), default=sorted(FAMILIES))
    cli.add_argument('--scope', choices=['all','unfinalized','workers'], default='all')
    mode = cli.add_mutually_exclusive_group()
    mode.add_argument('--segments', type=int, help='各實體輸入的首、尾各讀多少段')
    mode.add_argument('--full', action='store_true', help='逐筆讀所選範圍的已封檔案')
    args = cli.parse_args()
    if args.segments is not None and args.segments < 1:
        cli.error('--segments must be positive')
    return args


def main():
    # 暫存比對索引只寫在 raw_history/output，結束即刪除。報告只記錄量度結果。
    args = arguments()
    configure_logging()
    with gzip.open(args.inventory,'rt',encoding='utf8') as handle:
        inventory = json.load(handle)
    folder = STEP2_ROOT/'raw_history'/'output'
    folder.mkdir(exist_ok=True)
    limit = 0 if args.full else args.segments
    with tempfile.TemporaryDirectory(dir=folder) as scratch, closing(sqlite3.connect(Path(scratch)/'tmp.db')) as db:
        init_trades(db)
        result = audit(inventory, args.exchange, limit, args.scope, db)
    stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S-%fZ')
    path = folder/f'audit-{stamp}.json.gz'
    with gzip.open(path, 'xt', encoding='utf8') as dest:
        json.dump(result, dest, ensure_ascii=False, indent=2)
    print('檢查模式', result['mode'], '報告', relative(path))
    if limit is None:
        print('只分析現有盤點，沒有重新讀原文。未取得首尾樣本的輸入', sum(not r['sections'] for r in result['runs']))
    else:
        print('分段讀取或序號異常', result['issues'], '深度前序待查', result['chain_alerts'])
    for diff in result['settings']:
        if diff['exchange'] == 'okx':
            print(diff['path'], '舊有來源', diff['count'], '與正式配置相同', diff['shared'],
                  '正式配置新增',len(diff['new']), '舊版專有',len(diff['old']))
    for row in result['boundaries']:
        print(row['left'],'→',row['right'],f"{row['distance_us']/1e6:+.3f}s",
              '來源正間隔',row['positive_intervals'],'共同配置未能比對',len(row['common_not_observed_both']))
    for feed, entry in result['okx_trades'].items():
        print(feed,'聚合多筆',entry.get('multi_match_rows',0),'逐筆對照',dict(entry['outcomes']))
    for state in result['archive_health']:
        if state.get('merged_sequence_gaps') is None:
            print('合併器未提供逐路缺口',state['path'],state.get('error',''))
        elif state['merged_sequence_gaps']:
            print('合併器已登記缺口',state['path'],state['merged_sequence_gaps'])
    return int(bool(result['issues']))


if __name__ == '__main__':
    try:
        sys.exit(main())
    except READ_ERRORS as exc:
        LOG.error('event=history_audit_failed error=%s', exc)
        sys.exit(1)
