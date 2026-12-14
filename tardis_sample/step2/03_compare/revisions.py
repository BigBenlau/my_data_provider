"""檢核事件日、目標序列與版本，再由相同引擎執行歷史修訂。"""
from pathlib import Path

from common import utc
from common.source_coverage import DAY_US,MARGIN_US
from .event_window import Scope, capture_end, days, normalization, union

from .quality import strict_failures
from .discovery import files, timestamp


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


def revisions_for_day(compare,ours, tardis, out, scope, day, cache, history, jobs, max_keys, required):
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
              if r['date']==day and r['assessment'] not in ('invalid_input','missing_both','missing_local')}
    if not required.issubset(actual) or not actual:
        return dict(status='needs_combined_replay' if revised else 'needs_local_history',
                    output=str(dest/'comparison.json'),local_sources=evidence,missing_targets=sorted(required-actual))
    return dict(strict_failed=strict_failures(child),targets=sorted(required),status='compared' if end==high else 'compared_to_cutoff',start_us=start,end_us_exclusive=end,
                output=str(dest/'comparison.json'),ours=str(local))


def revised_reports(compare,ours, tardis, out, refs, scope, start, end, cache, history, jobs, max_keys):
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
            result[day] = revisions_for_day(compare,ours,tardis,out,scope,day,cache,history,jobs,max_keys,dirty[day])
    return result
