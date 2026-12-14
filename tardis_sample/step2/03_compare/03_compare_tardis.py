#!/usr/bin/env python3
"""第 03 階段離線比對本地 CSV 與 Tardis CSV。直接執行會使用檔頭的每日設定。"""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

# 直接以腳本執行時，以腳本位置找到 Step2 共用套件。
if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    __package__ = Path(__file__).resolve().parent.name

from common import SCHEMAS, STEP2_ROOT, atomic_json, LOG, configure_logging, utc
from common.segments import utc_day
from common.source_coverage import DAY_US,MARGIN_US
from .csv_input import read_csv, read_rows, receipt_for
from .event_window import CsvIdentityError, References, Scope, normalization, report_version, upstream_summary, verify_report, signature

# Server 日常設定。直接執行腳本會比對這家交易所的一個完整 UTC 日。
DEFAULT_DATE = '2026-11-28'
DEFAULT_EXCHANGE = 'binance'
DEFAULT_BATCH = 'run002+1126'
DEFAULT_JOBS = 4
NORMALIZED_ROOT = STEP2_ROOT / '02_normalize_tardis' / 'output' / DEFAULT_BATCH
TARDIS_ROOT = STEP2_ROOT.parent / 'datasets'
REPORT_ROOT = STEP2_ROOT / '03_compare' / 'output' / DEFAULT_BATCH
REFERENCE_INDEX = REPORT_ROOT / '.tardis-event-days.sqlite'

from .discovery import files, timestamp, daily_ours as discover
from .engine import DEFAULT_MAX_KEYS, load, day_results, canonical_values, compare_pair, run_pair_job
from .quality import aggregate, strict_failures, quality, fingerprint
from .revisions import revised_reports


def daily_ours(day,exchange,root=None):
    # 保留原有的預設批次參數。
    return discover(day,exchange,root or NORMALIZED_ROOT)


def compare(ours, tardis, output, start, end, *, reference_index=None, local_history=None, require_normalization_report=False, jobs=1, book_ticker_max_keys=DEFAULT_MAX_KEYS, _revise=True):
    # 每個 UTC 事件日只比較一次。已索引的其他接收日仍可提供本日事件。
    if start >= end:
        raise ValueError('invalid comparison interval')
    if jobs < 1 or book_ticker_max_keys < 1:
        raise ValueError('jobs and book_ticker_max_keys must be positive integers')
    output = Path(output)
    version = report_version(ours)
    upstream = normalization(ours,require_normalization_report)
    verify_report(ours,version)
    own, ref = files(ours), files(tardis)
    versions = {p:signature(p) for p in (*own.values(),*ref.values())}
    scope = Scope(upstream,own,ref,start,end)
    if not own and not scope.spans:
        raise ValueError('no collected CSV files or configured sources')
    if output.exists():
        raise FileExistsError(output)
    output.parent.mkdir(parents=True,exist_ok=True)
    cache = reference_index or output.parent/'.tardis-event-days.sqlite'
    with TemporaryDirectory(dir=output.parent) as temporary:
        stage = Path(temporary)/'result'
        stage.mkdir()
        if Path(cache).resolve().is_relative_to(output.resolve()):
            cache = stage/Path(cache).resolve().relative_to(output.resolve())
            cache.parent.mkdir(parents=True,exist_ok=True)
        report = build_report(ours,tardis,stage,own,ref,scope,start,end,cache,local_history,_revise,jobs,book_ticker_max_keys)
        verify_report(ours,version)
        if any(signature(p)!=sig for p,sig in versions.items()) or own!=files(ours) or ref!=files(tardis):
            raise ValueError('CSV changed during comparison')
        if output.exists():
            raise FileExistsError(output)
        stage.rename(output)
        LOG.info('event=comparison_finished files=%s output=%s',len(report['results']),output)
    return report


def build_report(ours, tardis, output, own, ref, scope, start, end, cache, history, revise, jobs, max_keys):
    # 主報告與各修訂版先在暫存目錄完成，整批通過來源版本檢查才可發布。
    refs = References(ref,cache,read_rows,SCHEMAS,time_fields=(2,3))
    LOG.info('event=comparison_started ours=%s tardis=%s start_us=%s end_us=%s jobs=%s book_ticker_max_keys=%s',
             ours,tardis,start,end,jobs,max_keys)
    results = day_results(output,own,refs,scope,jobs,max_keys)
    report = dict(contract_version=1,comparison_rules='trade_id_and_content_or_event_multiset_v1',
                  reference_index=refs.metrics,
                  start_us=start,end_us_exclusive=end,scope_basis=scope.basis,receive_margin_us=MARGIN_US,
                  effective_start_us=scope.start,effective_end_us_exclusive=scope.end,upstream=upstream_summary(scope.report,ours),
                  invalid_pairs=sum(r['assessment']=='invalid_input' for r in results),
                  results=results,coverage_by_market_type=aggregate(results))
    if revise:
        report['revisions'] = revised_reports(compare,ours,tardis,output,refs,scope,start,end,cache,history,jobs,max_keys)
    report.update(quality=quality(report,scope.report),implementation_sha256=fingerprint(),
                  reference_versions={str(p):v for p,v in sorted(refs.signatures.items())})
    atomic_json(output/'comparison.json',report)
    return report


def cli_window(day, start, end):
    # 日常使用 UTC 整日；自訂時窗仍接受原有的 ISO 時間與 epoch 微秒。
    if start is None and end is None:
        day = utc_day(DEFAULT_DATE if day is None else day)
        midnight = timestamp(day + 'T00:00:00Z')
        return day, midnight, midnight + DAY_US
    if day is not None or start is None or end is None:
        raise ValueError('請使用 --date，或同時指定 --start 和 --end')
    low, high = timestamp(start), timestamp(end)
    if low >= high:
        raise ValueError('invalid comparison interval')
    return utc(low), low, high


def cli_options():
    # 路徑與效能參數可個別覆寫，舊指令指定的輸入、輸出和索引位置仍然有效。
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--date', help=f'UTC 事件日期 YYYY-MM-DD（預設 {DEFAULT_DATE}）')
    p.add_argument('--exchange', choices=('binance', 'bybit', 'okx', 'coinbase', 'upbit'),
                   help=f'自動選取的 02 交易所目錄（預設 {DEFAULT_EXCHANGE}）')
    local = p.add_mutually_exclusive_group()
    local.add_argument('--normalized-root',type=Path,help='02 批次、每日或舊版 merged 根目錄')
    local.add_argument('--ours', type=Path, help='直接指定單家 02 輸出目錄')
    p.add_argument('--tardis', type=Path, default=TARDIS_ROOT, help='Tardis 參考資料根目錄（預設 %(default)s）')
    p.add_argument('--output', type=Path, help='指定新的報告目錄（預設依事件日、交易所及執行時間建立）')
    p.add_argument('--start', help='自訂比對起點（含）')
    p.add_argument('--end', help='自訂比對終點（不含）')
    p.add_argument('--reference-index',type=Path,help='可共用的參考檔事件日索引')
    p.add_argument('--local-history',type=Path,help='較早的 02 輸出根，或其依 UTC 日期排列的父目錄')
    p.add_argument('--strict',action='store_true',help='保留診斷後對無效輸入、缺檔或未完成修訂回傳非零')
    p.add_argument('--require-normalization-report',action='store_true',help='明確指定 --ours 時也要求已完成的 02 報告')
    p.add_argument('--jobs', type=int, default=DEFAULT_JOBS, help='並行程序數上限（預設 %(default)s）')
    p.add_argument('--book-ticker-max-keys', type=int, default=DEFAULT_MAX_KEYS,
                   help='每個 worker 的 book_ticker 兩側合計相異事件鍵額度，到達時分批寫入磁碟（預設 %(default)s）')
    a=p.parse_args()
    if min(a.jobs, a.book_ticker_max_keys) < 1:
        p.error('--jobs and --book-ticker-max-keys must be positive integers')
    try:
        day, a.start, a.end = cli_window(a.date, a.start, a.end)
        meta = normalization(a.ours) if a.ours else {}
        family = meta.get('family')
        if family and a.exchange and family!=a.exchange:
            raise ValueError('--exchange disagrees with normalization report')
        exchange = family or a.exchange or (a.ours.resolve().name if a.ours is not None else DEFAULT_EXCHANGE)
        if a.ours is None:
            if (a.end - 1) // DAY_US != a.start // DAY_US:
                raise ValueError('跨日比對請用 --ours 指定涵蓋該時窗的 02 輸出目錄')
            a.ours = daily_ours(day,exchange,a.normalized_root)
            a.require_normalization_report = True
    except ValueError as exc:
        p.error(str(exc))
    if a.output is None:
        stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S.%fZ')
        a.output = REPORT_ROOT / day / exchange / stamp
        if a.reference_index is None:
            a.reference_index = REFERENCE_INDEX
    return a


def main():
    # 依 CLI 或檔頭預設啟動比對，輸出本次實際發布的報告路徑。
    configure_logging()
    a = cli_options()
    r=compare(a.ours,a.tardis,a.output,a.start,a.end,
              reference_index=a.reference_index,local_history=a.local_history,require_normalization_report=a.require_normalization_report,
              jobs=a.jobs,book_ticker_max_keys=a.book_ticker_max_keys)
    print(json.dumps({'comparisons':len(r['results']),'report':str(Path(a.output)/'comparison.json')}))
    if a.strict and strict_failures(r):
        raise SystemExit(2)


if __name__=='__main__':main()
