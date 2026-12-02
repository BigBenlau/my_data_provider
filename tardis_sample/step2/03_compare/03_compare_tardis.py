#!/usr/bin/env python3
"""第 03 階段：在明確的共同時間窗內，比較本地 CSV 與 Tardis CSV；不連線下載。"""
import argparse
from collections import Counter
from contextlib import closing
import csv
from datetime import datetime,timezone
import gzip
import json
from pathlib import Path
import sys
import sqlite3
from tempfile import TemporaryDirectory

# 直接以腳本執行時，以腳本位置找到 Step2 共用套件。
if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    __package__ = Path(__file__).resolve().parent.name

from common import SCHEMAS,BBO,dec,encode,atomic_json,LOG,configure_logging,utc
from common.source_coverage import DAY_US,MARGIN_US
from .event_window import (CsvIdentityError, References, Scope, capture_end, days, normalization, report_version,
                           signature, union, upstream_summary, verify_report)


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


def read_csv(path,schema,*,invalid=None):
    # 串流讀取並核對欄位順序；允許空的清算參考檔。
    opener=gzip.open if path.name.endswith('.gz') else open
    with opener(path,'rt',newline='') as f:
        reader=csv.DictReader(f)
        if reader.fieldnames is None:return  # 允許清算參考檔為零位元組。
        if reader.fieldnames!=schema:raise ValueError(f'schema mismatch: {path}')
        market = path.parent.parent.name
        symbol = path.name.removesuffix('.gz').removesuffix('.csv').split('_',1)[1]
        for row in reader:
            if (row.get('exchange'),row.get('symbol')) != (market,symbol):
                detail = dict(path=str(path),line=reader.line_num,expected=dict(exchange=market,symbol=symbol),
                              actual=dict(exchange=row.get('exchange'),symbol=row.get('symbol')))
                if invalid is None:
                    raise CsvIdentityError(detail)
                invalid(detail,row)
                continue
            yield row


def canonical(row,fields):
    # 把指定欄位轉成可比較表示；數值消除格式差異，ID 與方向保持字串。
    nonnumeric={'exchange','symbol','id','side'}
    return json.dumps([row.get(k,'') if k in nonnumeric or row.get(k,'')=='' else encode(dec(row[k])) for k in fields],separators=(',',':'))


def load(db,path,target,which,start,end,intervals=None,signatures=None):
    # 每個實體檔只載入一次，雙側共用同一組事件時間窗；無覆蓋與有效空檔分開。
    paths = path if isinstance(path,(list,tuple)) else [path] if path is not None else []
    result = dict(exists=bool(paths), rows=0, first_us=None, last_us=None, paths=[str(p) for p in paths])
    for member in paths:
        before = signatures[member] if signatures is not None else signature(member)
        try:
            count,low,high = load_member(db,member,target,which,intervals if intervals is not None else [(start,end)])
        except CsvIdentityError as exc:
            raise CsvIdentityError(dict(exc.detail,side=which)) from exc
        if signature(member) != before:
            raise ValueError(f'CSV changed during comparison: {member}')
        result['rows'] += count
        if count:
            result['first_us'] = low if result['first_us'] is None else min(low,result['first_us'])
            result['last_us'] = high if result['last_us'] is None else max(high,result['last_us'])
    return result


def load_member(db,path,target,which,intervals):
    # 只載入共同時間窗內的列到磁碟 SQLite，保留重複計數與接收時間。
    count=0;low=high=None
    schema=SCHEMAS[target]
    for row in read_csv(path,schema):
        t=int(row['timestamp'])
        if not any(a<=t<b for a,b in intervals):continue
        count+=1;low=t if low is None else min(low,t);high=t if high is None else max(high,t)
        if target=='trades':
            if not row['id']:raise ValueError('trade row missing id')
            k=row['id'];value=canonical(row,['timestamp','side','price','amount']);state=None
        else:
            value=canonical(row,[k for k in schema if k not in ('local_timestamp','exchange','symbol')]);k=value
            state=canonical(row,BBO) if target in ('quotes','book_ticker') else None
        db.execute(f'INSERT INTO {which} VALUES (?,?,?,?,?) ON CONFLICT(k,v) DO UPDATE SET n=n+1,local=min(local,excluded.local)',
                   (k,value,1,int(row['local_timestamp']),state))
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


def compare_events(db, row):
    # 非成交資料保留重複次數比較；最佳價另計狀態覆蓋，避免誤判接收時間差。
    a, b = row['ours'], row['tardis']
    target, market = row['type'], row['exchange']
    matches=db.execute('SELECT coalesce(sum(min(a.n,b.n)),0) FROM ours a JOIN tardis b ON a.k=b.k AND a.v=b.v').fetchone()[0]
    row.update(exact_event_rows_matched=matches,unmatched_ours_rows=a['rows']-matches,unmatched_tardis_rows=b['rows']-matches,
               interpretation='Exact event timestamp+values excluding local_timestamp; differing publishing/snapshot/OI cadence is not proof of loss.')
    if target in ('quotes','book_ticker'):
        states=db.execute('SELECT count(*) FROM (SELECT DISTINCT state FROM ours INTERSECT SELECT DISTINCT state FROM tardis)').fetchone()[0]
        row['shared_bbo_states']=states
        row['ours_unique_bbo_states']=db.execute('SELECT count(DISTINCT state) FROM ours').fetchone()[0]
        row['tardis_unique_bbo_states']=db.execute('SELECT count(DISTINCT state) FROM tardis').fetchone()[0]
        if market=='binance' and target=='book_ticker':row['timestamp_note']='Spot bookTicker has no E; timestamp falls back to each collector local time. Prefer state coverage.'


def compare_pair(db, identity, ours, reference, start, end, intervals=None, signatures=None):
    # 每個商品、日期與資料類型獨立載入，缺少參考檔或空窗都明確標示。
    market, target, day, symbol = identity
    for table in ('ours', 'tardis'):
        db.execute(f'DROP TABLE IF EXISTS {table}')
        db.execute(f'CREATE TABLE {table}(k TEXT,v TEXT,n INTEGER,local INTEGER,state TEXT,PRIMARY KEY(k,v)) WITHOUT ROWID')
    a = load(db, ours, target, 'ours', start, end, intervals)
    b = load(db, reference, target, 'tardis', start, end, intervals, signatures)
    row = dict(exchange=market, symbol=symbol, type=target, date=day, ours=a, tardis=b)
    if target == 'trades':
        compare_trades(db, row)
    else:
        compare_events(db, row)
    for table in ('ours', 'tardis'):
        row[table]['duplicate_identical_rows'] = db.execute(f'SELECT coalesce(sum(n-1),0) FROM {table}').fetchone()[0]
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


def day_results(db, own, refs, scope):
    # 列出完整設定範圍，即使某商品全日兩側都缺檔，也留下可查的列。
    results = []
    for series in sorted(scope.spans):
        market,target,symbol = series
        for day in days(scope.start,scope.end):
            stamp = day*DAY_US
            spans = scope.intervals(series,stamp,stamp+DAY_US)
            if not spans:
                continue
            key = market,target,utc(stamp),symbol
            try:
                paths, missing = refs.selection(key,spans)
                row = compare_pair(db,key,own.get(key),paths,spans[0][0],spans[-1][1],spans,refs.signatures)
            except CsvIdentityError as exc:
                channels,counts = scope.evidence(series,spans)
                results.append(dict(exchange=market,symbol=symbol,type=target,date=key[2],assessment='invalid_input',
                                    diagnostics=[exc.detail],reference_coverage=None,event_intervals_us=spans,
                                    native_channels=channels,raw_receive_day_counts=counts))
                continue
            channels, counts = scope.evidence(series,spans)
            row.update(event_intervals_us=spans, native_channels=channels, raw_receive_day_counts=counts,
                       missing_reference_receive_dates=missing, reference_coverage='provisional' if missing else 'available',
                       timestamp_basis='exchange_or_receive_fallback' if market=='binance' and target=='book_ticker' else 'mapped_timestamp')
            row['normalization_receive_time_fallbacks'] = scope.fallbacks.get(key,[])
            if row['normalization_receive_time_fallbacks']:
                row['timestamp_basis'] = 'includes_receive_time_fallback'
            row['local_evidence'] = ('observed_rows' if row['ours']['rows'] else 'no_native_records' if channels and not counts
                                     else 'header_only_or_no_events_in_window' if row['ours']['exists'] else 'missing_file')
            results.append(row)
    return sorted(results,key=lambda r:(r['exchange'],r['type'],r['date'],r['symbol']))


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


def revisions_for_day(ours, tardis, out, scope, day, cache, history):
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
        if spans==[[start,end]] and (path==revised or end==high):
            if revised is None or path==revised:
                chosen = path,end
                break
    if not chosen:
        return dict(status='needs_combined_replay' if revised else 'needs_local_history',local_sources=evidence)
    local,end = chosen
    dest = Path('revisions')/day
    compare(local,tardis,out/dest,start,end,reference_index=cache,require_normalization_report=True,_revise=False)
    return dict(status='compared' if end==high else 'compared_to_cutoff',start_us=start,end_us_exclusive=end,
                output=str(dest/'comparison.json'),ours=str(local))


def revised_reports(ours, tardis, out, refs, scope, start, end, cache, history):
    # 新收到的原文或參考會指向事件日，日中校正保留該版的明確截止時刻。
    dirty = set(scope.report.get('revisions',{}))
    incoming_dates = {utc(n*DAY_US) for n in days(start,end+MARGIN_US)}
    for series in scope.spans:
        if series not in refs.events and any(d in incoming_dates for d,_ in refs.by_series[series]):
            refs.prepare(series)
    for number in days(start,end+MARGIN_US):
        for day,first,last,earliest_event in refs.late.get(utc(number*DAY_US),()):
            if first<end+MARGIN_US and last>=start and earliest_event<start:
                dirty.add(day)
    result = {}
    for day in sorted(dirty):
        stamp = timestamp(day+'T00:00:00Z')
        if not (start<=stamp and stamp+DAY_US<=end):
            result[day] = revisions_for_day(ours,tardis,out,scope,day,cache,history)
    return result


def compare(ours, tardis, output, start, end, *, reference_index=None, local_history=None, require_normalization_report=False, _revise=True):
    # 每個 UTC 事件日只比較一次。已索引的其他接收日仍可提供本日事件。
    if start >= end:
        raise ValueError('invalid comparison interval')
    output = Path(output)
    version = report_version(ours)
    upstream = normalization(ours,require_normalization_report)
    verify_report(ours,version)
    own, ref = files(ours), files(tardis)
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
        report = build_report(ours,tardis,stage,own,ref,scope,start,end,cache,local_history,_revise)
        verify_report(ours,version)
        if output.exists():
            raise FileExistsError(output)
        stage.rename(output)
        LOG.info('event=comparison_finished files=%s output=%s',len(report['results']),output)
    return report


def build_report(ours, tardis, output, own, ref, scope, start, end, cache, history, revise):
    # 主報告與各修訂版先在暫存目錄完成，整批通過來源版本檢查才可發布。
    refs = References(ref,cache,read_csv,SCHEMAS)
    LOG.info('event=comparison_started ours=%s tardis=%s start_us=%s end_us=%s',ours,tardis,start,end)
    try:
        with closing(sqlite3.connect(output/'.compare.sqlite')) as db:
            results = day_results(db,own,refs,scope)
        report = dict(start_us=start,end_us_exclusive=end,scope_basis=scope.basis,receive_margin_us=MARGIN_US,
                      effective_start_us=scope.start,effective_end_us_exclusive=scope.end,upstream=upstream_summary(scope.report,ours),
                      invalid_pairs=sum(r['assessment']=='invalid_input' for r in results),
                      results=results,coverage_by_market_type=aggregate(results))
        if revise:
            report['revisions'] = revised_reports(ours,tardis,output,refs,scope,start,end,cache,history)
        atomic_json(output/'comparison.json',report)
        return report
    finally:
        (output/'.compare.sqlite').unlink(missing_ok=True)


def main():
    # 解析第 03 階段的兩份資料與共同時間窗，輸出對帳報告位置。
    configure_logging()
    p=argparse.ArgumentParser(description=__doc__)
    for k in ('ours','tardis','output','start','end'):p.add_argument('--'+k,required=True)
    p.add_argument('--reference-index',type=Path,help='可共用的參考檔事件日索引')
    p.add_argument('--local-history',type=Path,help='較早的 02 輸出根，或其依 UTC 日期排列的父目錄')
    p.add_argument('--require-normalization-report',action='store_true',help='排程只接受具有已完成 02 報告的輸入')
    a=p.parse_args()
    r=compare(a.ours,a.tardis,a.output,timestamp(a.start),timestamp(a.end),
              reference_index=a.reference_index,local_history=a.local_history,require_normalization_report=a.require_normalization_report)
    print(json.dumps({'comparisons':len(r['results']),'report':str(Path(a.output)/'comparison.json')}))
if __name__=='__main__':main()
