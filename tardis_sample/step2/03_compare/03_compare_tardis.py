#!/usr/bin/env python3
"""第 03 階段離線比對本地 CSV 與 Tardis CSV。直接執行會使用檔頭的每日設定。"""
import argparse
from collections import Counter
from concurrent.futures import ProcessPoolExecutor, as_completed
from contextlib import closing
from datetime import datetime,timezone
import json
from multiprocessing import get_context
from pathlib import Path
import sys
import sqlite3
from tempfile import TemporaryDirectory

# 直接以腳本執行時，以腳本位置找到 Step2 共用套件。
if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    __package__ = Path(__file__).resolve().parent.name

from common import SCHEMAS,BBO,STEP2_ROOT,dec,encode,atomic_json,LOG,configure_logging,utc
from common.segments import utc_day
from common.source_coverage import DAY_US,MARGIN_US
from .book_ticker import count_book_ticker
from .csv_input import load_files, read_csv, read_rows, receipt_for
from .event_window import (CsvIdentityError, References, Scope, capture_end, days, normalization, report_version,
                           union, upstream_summary, verify_report, signature)

# Server 日常設定。直接執行腳本會比對這家交易所的一個完整 UTC 日。
DEFAULT_DATE = '2026-11-28'
DEFAULT_EXCHANGE = 'binance'
DEFAULT_BATCH = 'run002+1126'
DEFAULT_JOBS = 4
DEFAULT_MAX_KEYS = 1_000_000  # 每個 worker 的 book_ticker 事件鍵額度
NORMALIZED_ROOT = STEP2_ROOT / '02_normalize_tardis' / 'output' / DEFAULT_BATCH
TARDIS_ROOT = STEP2_ROOT.parent / 'datasets'
REPORT_ROOT = STEP2_ROOT / '03_compare' / 'output' / DEFAULT_BATCH
REFERENCE_INDEX = REPORT_ROOT / '.tardis-event-days.sqlite'
PREFERRED_SAMPLE = 'sample-2026-11-28-AA3VKI'  # 同日有多份時優先使用的 02 批次

TEXT_FIELDS = frozenset(('exchange', 'symbol', 'id', 'side'))
KEY_ENCODER = json.JSONEncoder(separators=(',', ':'))


def timestamp(value):
    # 接受 epoch 微秒或含時區的 ISO 時間；拒絕模糊的無時區時間。
    if value.isdigit():return int(value)
    dt=datetime.fromisoformat(value.replace('Z','+00:00'))
    if dt.tzinfo is None:raise ValueError('ISO timestamp must include timezone')
    return int(dt.timestamp()*1e6)


def files(root):
    # 尋找標準目錄內的 CSV/gzip，依市場、類型、日期、商品建立索引並拒絕重複來源。
    result={}
    for p in Path(root).glob('*/*/*_*.csv*'):
        if not (p.name.endswith('.csv') or p.name.endswith('.csv.gz')):continue
        market,target=p.parent.parent.name,p.parent.name
        if target not in SCHEMAS:continue
        stem=p.name.removesuffix('.gz').removesuffix('.csv');day,symbol=stem.split('_',1)
        k=(market,target,day,symbol)
        if k in result:raise ValueError(f'duplicate CSV/gzip source for {k}')
        result[k]=p
    return result


def canonical_values(row, fields):
    # 每個欄位只取值一次，數值消除格式差異，ID、方向與空值沿用原表示。
    values = []
    for field in fields:
        value = row.get(field, '')
        if field not in TEXT_FIELDS and value != '':
            value = encode(dec(value))
        values.append(value)
    return values


def load(db,path,target,which,start,end,intervals=None,signatures=None,receipt=None):
    # 每個實體檔只載入一次，雙側共用同一組事件時間窗；無覆蓋與有效空檔分開。
    spans = intervals if intervals is not None else [(start, end)]
    return load_files(path, which, signatures, lambda member: load_member(db, member, target, which, spans, receipt))


def load_member(db,path,target,which,intervals,receipt=None):
    # 只載入共同時間窗內的列到磁碟 SQLite，保留重複計數與接收時間。
    count=0;low=high=None
    schema=SCHEMAS[target]
    is_trade = target == 'trades'
    is_bbo = target in ('quotes', 'book_ticker')
    if is_bbo:
        fields = ('timestamp', *BBO)
    elif is_trade:
        fields = ('timestamp', 'side', 'price', 'amount')
    else:
        fields = [field for field in schema if field not in ('local_timestamp', 'exchange', 'symbol')]
    upsert = (f'INSERT INTO {which} VALUES (?,?,?,?,?) ON CONFLICT(k,v) '
              'DO UPDATE SET n=n+1,local=min(local,excluded.local)')
    for row in read_csv(path,schema,receipt=receipt):
        t=int(row['timestamp'])
        if not any(a<=t<b for a,b in intervals):continue
        count+=1;low=t if low is None else min(low,t);high=t if high is None else max(high,t)
        if is_trade and not row['id']:
            raise ValueError('trade row missing id')
        values = canonical_values(row, fields)
        value = KEY_ENCODER.encode(values)
        # BBO 事件鍵含時間，狀態鍵只取後面四欄，兩者共用同一組已正規化價量。
        state = KEY_ENCODER.encode(values[1:]) if is_bbo else None
        key = row['id'] if is_trade else value
        db.execute(upsert, (key, value, 1, int(row['local_timestamp']), state))
        if count%10000==0:db.commit()
    db.commit()
    return count,low,high


def compare_trades(db, row):
    # 成交以 ID 比較覆蓋與內容；本機接收時間差只作觀察，不等同純網路延遲。
    for table in ('ours','tardis'):db.execute(f'CREATE INDEX IF NOT EXISTS {table}_key ON {table}(k)')
    shared=db.execute('SELECT count(*) FROM (SELECT DISTINCT k FROM ours INTERSECT SELECT DISTINCT k FROM tardis)').fetchone()[0]
    only_a=db.execute('SELECT count(*) FROM (SELECT DISTINCT k FROM ours EXCEPT SELECT DISTINCT k FROM tardis)').fetchone()[0]
    only_b=db.execute('SELECT count(*) FROM (SELECT DISTINCT k FROM tardis EXCEPT SELECT DISTINCT k FROM ours)').fetchone()[0]
    same=db.execute('SELECT count(*) FROM (SELECT DISTINCT a.k FROM ours a JOIN tardis b ON a.k=b.k AND a.v=b.v)').fetchone()[0]
    mismatches=db.execute('SELECT DISTINCT a.k FROM ours a JOIN tardis b ON a.k=b.k WHERE NOT EXISTS(SELECT 1 FROM tardis c WHERE c.k=a.k AND c.v=a.v) LIMIT 20').fetchall()
    delta=db.execute('SELECT min(a.local-b.local),avg(a.local-b.local),max(a.local-b.local) FROM ours a JOIN tardis b ON a.k=b.k AND a.v=b.v').fetchone()
    row.update(shared_trade_ids=shared,only_ours_ids=only_a,only_tardis_ids=only_b,
               ids_with_matching_content=same,mismatch_id_examples=[x[0] for x in mismatches],
               local_time_difference_us={'min':delta[0],'mean':delta[1],'max':delta[2]},
               local_time_note='Ours minus Tardis receive time; includes host clock/path differences, not pure network latency.')
    row['tardis_id_coverage']=shared/(shared+only_b) if shared+only_b else None
    row['ours_id_coverage']=shared/(shared+only_a) if shared+only_a else None
    for table in ('ours','tardis'):
        row[table]['ids_with_conflicting_content']=db.execute(f'SELECT count(*) FROM (SELECT k FROM {table} GROUP BY k HAVING count(*)>1)').fetchone()[0]


def event_matches(row, matches):
    # 摘要共用同一個事件匹配分子，兩側各自保留未匹配數。
    row.update(exact_event_rows_matched=matches,unmatched_ours_rows=row['ours']['rows']-matches,
               unmatched_tardis_rows=row['tardis']['rows']-matches,
               interpretation='Exact event timestamp+values excluding local_timestamp; differing publishing/snapshot/OI cadence is not proof of loss.')


def compare_events(db, row):
    # 非成交資料保留重複次數比較；quotes 另計狀態覆蓋。
    matches=db.execute('SELECT coalesce(sum(min(a.n,b.n)),0) FROM ours a JOIN tardis b ON a.k=b.k AND a.v=b.v').fetchone()[0]
    event_matches(row, matches)
    if row['type'] == 'quotes':
        states=db.execute('SELECT count(*) FROM (SELECT DISTINCT state FROM ours INTERSECT SELECT DISTINCT state FROM tardis)').fetchone()[0]
        row['shared_bbo_states']=states
        row['ours_unique_bbo_states']=db.execute('SELECT count(DISTINCT state) FROM ours').fetchone()[0]
        row['tardis_unique_bbo_states']=db.execute('SELECT count(DISTINCT state) FROM tardis').fetchone()[0]


def compare_sqlite_pair(db, row, ours, reference, start, end, intervals, signatures, receipt=None):
    # 成交與其他 channel 沿用原有的磁碟事件索引。
    target = row['type']
    for table in ('ours', 'tardis'):
        db.execute(f'DROP TABLE IF EXISTS {table}')
        db.execute(f'CREATE TABLE {table}(k TEXT,v TEXT,n INTEGER,local INTEGER,state TEXT,PRIMARY KEY(k,v)) WITHOUT ROWID')
    row['ours'] = load(db, ours, target, 'ours', start, end, intervals, receipt=receipt)
    row['tardis'] = load(db, reference, target, 'tardis', start, end, intervals, signatures)
    if target == 'trades':
        compare_trades(db, row)
    else:
        compare_events(db, row)
    for table in ('ours', 'tardis'):
        row[table]['duplicate_identical_rows'] = db.execute(f'SELECT coalesce(sum(n-1),0) FROM {table}').fetchone()[0]


def compare_pair(db, identity, ours, reference, start, end, intervals=None, signatures=None, max_keys=DEFAULT_MAX_KEYS, receipt=None):
    # 各商品單獨比對，缺檔與有效空窗保持原有區別。
    market, target, day, symbol = identity
    row = dict(exchange=market, symbol=symbol, type=target, date=day)
    if target == 'book_ticker':
        spans = intervals if intervals is not None else [(start, end)]
        matches = count_book_ticker(db, row, ours, reference, spans, signatures, max_keys, receipt)
        event_matches(row, matches)
        if market == 'binance':
            row['timestamp_note'] = 'Spot bookTicker has no E; timestamp falls back to each collector local time. Prefer state coverage.'
    else:
        compare_sqlite_pair(db, row, ours, reference, start, end, intervals, signatures, receipt)
    a, b = row['ours'], row['tardis']
    if not a['exists'] and not b['exists']:
        row['assessment'] = 'missing_both'
    elif not a['exists']:
        row['assessment'] = 'missing_local'
    elif not b['exists']:
        row['assessment'] = 'missing_reference'
    elif not a['rows'] or not b['rows']:
        row['assessment'] = 'empty_window'
    else:
        row['assessment'] = 'compared'
    LOG.info('event=comparison_file_complete market=%s type=%s symbol=%s date=%s assessment=%s ours_rows=%s reference_rows=%s',
             market, target, symbol, day, row['assessment'], a['rows'], b['rows'])
    return row


def pair_windows(own, refs, scope):
    # 大檔先交給 worker，完全缺檔的設定商品也保留在工作清單。
    tasks = []
    for series in sorted(scope.spans):
        market, target, symbol = series
        for day in days(scope.start, scope.end):
            stamp = day * DAY_US
            spans = scope.intervals(series, stamp, stamp + DAY_US)
            if spans:
                key = market, target, utc(stamp), symbol
                size = sum(p.stat().st_size for p in (own.get(key), refs.files.get(key)) if p is not None)
                tasks.append((size, key, spans))
    return sorted(tasks, key=lambda item: -item[0])


def invalid_pair(key, detail):
    # 只隔離身分不符的這一組，保留來源側與行號。
    market, target, day, symbol = key
    return dict(exchange=market, symbol=symbol, type=target, date=day, assessment='invalid_input',
                diagnostics=[detail], reference_coverage=None)


def run_pair_job(scratch, key, ours, paths, spans, signatures, max_keys, receipt):
    # worker 自行開檔與暫存資料庫，程序間只交換路徑、時窗及結果。
    with TemporaryDirectory(dir=scratch) as work, closing(sqlite3.connect(Path(work)/'counts.sqlite')) as db:
        try:
            return compare_pair(db, key, ours, paths, spans[0][0], spans[-1][1], spans, signatures, max_keys, receipt)
        except CsvIdentityError as exc:
            return invalid_pair(key, exc.detail)


def annotate_pair(row, scope, key, spans, missing):
    # 比對工作完成後，由主程序補齊設定範圍與參考覆蓋。
    market, target, _, symbol = key
    channels, counts = scope.evidence((market, target, symbol), spans)
    row.update(event_intervals_us=spans,native_channels=channels,raw_receive_day_counts=counts,
               native_dependencies=scope.dependencies[market,target,symbol])
    if row['assessment'] != 'invalid_input':
        row.update(missing_reference_receive_dates=missing, reference_coverage='provisional' if missing else 'available',
                   timestamp_basis='exchange_or_receive_fallback' if market=='binance' and target=='book_ticker' else 'mapped_timestamp')
        row['normalization_receive_time_fallbacks'] = scope.fallbacks.get(key, [])
        if row['normalization_receive_time_fallbacks']:
            row['timestamp_basis'] = 'includes_receive_time_fallback'
        row['local_evidence'] = ('observed_rows' if row['ours']['rows'] else 'no_native_records' if channels and not counts
                                 else 'header_only_or_no_events_in_window' if row['ours']['exists'] else 'missing_file')
    return row


def day_results(scratch, own, refs, scope, jobs=1, max_keys=DEFAULT_MAX_KEYS):
    # 共用日期索引由主程序準備，各市場、商品、channel 與事件日獨立排程。
    tasks = pair_windows(own, refs, scope)
    workers = min(jobs, len(tasks))
    pool = ProcessPoolExecutor(workers, mp_context=get_context('spawn'), initializer=configure_logging) if workers > 1 else None
    results, pending = [], {}
    try:
        for _, key, spans in tasks:
            try:
                paths, missing = refs.selection(key, spans)
            except CsvIdentityError as exc:
                results.append(annotate_pair(invalid_pair(key, exc.detail), scope, key, spans, []))
                continue
            inputs = (scratch, key, own.get(key), paths, spans, {p: refs.signatures[p] for p in paths}, max_keys,receipt_for(scope.report,own.get(key)))
            if pool is None:
                results.append(annotate_pair(run_pair_job(*inputs), scope, key, spans, missing))
            else:
                pending[pool.submit(run_pair_job, *inputs)] = key, spans, missing
        for future in as_completed(pending):
            results.append(annotate_pair(future.result(), scope, *pending[future]))
    finally:
        if pool is not None:
            pool.shutdown(wait=True, cancel_futures=True)
    return sorted(results, key=lambda r: (r['exchange'], r['type'], r['date'], r['symbol']))


def aggregate(results):
    # 有參考分母但本地整個商品漏收時計入零匹配；分母為零保留空值。
    totals = {}
    for row in results:
        key = row['exchange'],row['type']
        item = totals.setdefault(key,dict(exchange=key[0],type=key[1],reference=0,matched=0,provisional_pairs=0,invalid_pairs=0))
        if row['assessment']=='invalid_input':
            item['invalid_pairs'] += 1
            continue
        if row['type']=='trades':
            matched = row['shared_trade_ids']
            total = matched+row['only_tardis_ids']
        else:
            matched,total = row['exact_event_rows_matched'],row['tardis']['rows']
        item['reference'] += total
        item['matched'] += matched
        item['provisional_pairs'] += bool(row['missing_reference_receive_dates'])
    for item in totals.values():
        item['coverage_status'] = 'partial_invalid_input' if item['invalid_pairs'] else 'assessed'
        item['reference_coverage'] = item['matched']/item['reference'] if item['reference'] else None
    return list(totals.values())


def source_coverage(meta, start, end):
    # 校正版本還要核對來源 run 的有效區間；僅含一筆跨日遲到的 run 無法覆蓋整日。
    spans = []
    for item in meta.get('inputs',[]):
        a,b = item.get('started_us'),capture_end(item)
        if a is not None and b is not None:
            spans.append((max(start,a),min(end,b)))
    return union(spans)


def covers_targets(path, meta, scope, required, start, end):
    # 歷史報告可能缺少 family，沿用已登記市場與實際商品序列核驗。
    if meta.get('family') and scope.report.get('family') and meta['family']!=scope.report['family']:
        return False
    candidate = Scope(meta,files(path),{},start,end)
    return all(key in candidate.spans and candidate.intervals(key,start,end) for key in required)


def revisions_for_day(ours, tardis, out, scope, day, cache, history, jobs, max_keys, required):
    # 不同 run 的兩份 CSV 各自暖機與去重，需要 02 按同一組原文重播才能當成完整校正版。
    start = timestamp(day+'T00:00:00Z')
    high = start+DAY_US
    root = Path(ours)
    rel = scope.report.get('revisions',{}).get(day)
    revised = root/rel if rel else None
    candidates = [revised] if revised else []
    if history:
        candidates.extend([Path(history)/day,Path(history)])
    candidates.append(root)
    evidence = []
    chosen = None
    for path in dict.fromkeys(candidates):
        meta = normalization(path)
        if not meta:
            continue
        a,b = meta.get('start_us'),meta.get('end_us')
        if a is not None and a>start or b is not None and b<=start:
            continue
        end = min(high,b) if b is not None else high
        spans = source_coverage(meta,start,end)
        evidence.append(dict(ours=str(path),event_intervals_us=spans,runs=[v['run'] for v in meta.get('inputs',[]) if 'run' in v]))
        if not covers_targets(path,meta,scope,required,start,end):
            continue
        if spans==[[start,end]] and (path==revised or end==high):
            if revised is None or path==revised:
                chosen = path,end
                break
    if not chosen:
        return dict(status='needs_combined_replay' if revised else 'needs_local_history',local_sources=evidence)
    local,end = chosen
    dest = Path('revisions')/day
    child = compare(local,tardis,out/dest,start,end,reference_index=cache,require_normalization_report=True,
            jobs=jobs,book_ticker_max_keys=max_keys,_revise=False)
    actual = {(r['exchange'],r['type'],r['symbol']) for r in child['results']
              if r['date']==day and r['assessment']!='invalid_input'}
    if not required.issubset(actual) or not actual:
        return dict(status='needs_combined_replay',local_sources=evidence,missing_targets=sorted(required-actual))
    return dict(strict_failed=strict_failures(child),targets=sorted(required),status='compared' if end==high else 'compared_to_cutoff',start_us=start,end_us_exclusive=end,
                output=str(dest/'comparison.json'),ours=str(local))


def revised_reports(ours, tardis, out, refs, scope, start, end, cache, history, jobs, max_keys):
    # 新收到的原文或參考會指向事件日，日中校正保留該版的明確截止時刻。
    dirty = {day:set() for day in scope.report.get('revisions',{})}
    for item in scope.report.get('late_event_days',[]):
        if item['date'] in dirty:
            dirty[item['date']].add((item['exchange'],item['type'],item['symbol']))
    incoming_dates = {utc(n*DAY_US) for n in days(start,end+MARGIN_US)}
    for series in scope.spans:
        if series not in refs.events and any(d in incoming_dates for d,_ in refs.by_series[series]):
            refs.prepare(series)
    for number in days(start,end+MARGIN_US):
        for day,first,last,earliest_event,series in refs.late.get(utc(number*DAY_US),()):
            if first<end+MARGIN_US and last>=start and earliest_event<start:
                dirty.setdefault(day,set()).add(series)
    result = {}
    for day in sorted(dirty):
        stamp = timestamp(day+'T00:00:00Z')
        if not (start<=stamp and stamp+DAY_US<=end):
            result[day] = revisions_for_day(ours,tardis,out,scope,day,cache,history,jobs,max_keys,dirty[day])
    return result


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
                  reference_versions={str(p):v for p,v in sorted(refs.signatures.items())},
                  start_us=start,end_us_exclusive=end,scope_basis=scope.basis,receive_margin_us=MARGIN_US,
                  effective_start_us=scope.start,effective_end_us_exclusive=scope.end,upstream=upstream_summary(scope.report,ours),
                  invalid_pairs=sum(r['assessment']=='invalid_input' for r in results),
                  results=results,coverage_by_market_type=aggregate(results))
    if revise:
        report['revisions'] = revised_reports(ours,tardis,output,refs,scope,start,end,cache,history,jobs,max_keys)
    atomic_json(output/'comparison.json',report)
    return report


def daily_ours(day, exchange):
    # 只在指定事件日尋找 02 輸出，優先採用設定中已選定的同日批次。
    folders = [NORMALIZED_ROOT / 'daily' / day, *sorted(NORMALIZED_ROOT.glob(f'sample-{day}-*'))]
    matches = [folder / exchange for folder in folders if (folder / exchange / 'normalization_report.json').is_file()]
    preferred = NORMALIZED_ROOT / PREFERRED_SAMPLE / exchange
    if preferred in matches:
        return preferred
    if len(matches) == 1:
        return matches[0]
    if not matches:
        raise ValueError(f'{NORMALIZED_ROOT} 找不到 {day} 的 {exchange} 02 報告，可用 --ours 指定輸出目錄')
    paths = ', '.join(map(str, matches))
    raise ValueError(f'{day} 的 {exchange} 有多份 02 輸出，請用 --ours 指定其中一份：{paths}')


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
    p.add_argument('--ours', type=Path, help='直接指定單家 02 輸出目錄')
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
        exchange = a.exchange or (a.ours.resolve().name if a.ours is not None else DEFAULT_EXCHANGE)
        if a.ours is None:
            if (a.end - 1) // DAY_US != a.start // DAY_US:
                raise ValueError('跨日比對請用 --ours 指定涵蓋該時窗的 02 輸出目錄')
            a.ours = daily_ours(day, exchange)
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


def strict_failures(report):
    # 只有完整可用的雙側證據才能通過嚴格驗收，合法的雙側空窗可接受。
    if not report['results'] or report['upstream']['status']!='complete':
        return True
    if any(v['status']!='compared' or v.get('strict_failed') for v in report.get('revisions',{}).values()):
        return True
    for row in report['results']:
        if row['assessment'] not in ('compared','empty_window') or row.get('missing_reference_receive_dates'):
            return True
        if any(row.get(k) for k in ('only_ours_ids','only_tardis_ids','unmatched_ours_rows','unmatched_tardis_rows')):
            return True
        if row.get('shared_trade_ids')!=row.get('ids_with_matching_content'):
            return True
    return False


if __name__=='__main__':main()
