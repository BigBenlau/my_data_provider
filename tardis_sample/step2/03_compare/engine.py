"""共用事件鍵、成交內容與批次計數，按商品平行比對。"""
from concurrent.futures import ProcessPoolExecutor, as_completed
from contextlib import closing
import json
from functools import lru_cache
from multiprocessing import get_context
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory

from common import SCHEMAS, BBO, dec, encode, LOG, configure_logging, utc
from common.source_coverage import DAY_US
from .book_ticker import count_book_ticker
from .csv_input import load_files, read_csv, receipt_for
from .event_window import CsvIdentityError, days



DEFAULT_MAX_KEYS = 1_000_000
TEXT_FIELDS = frozenset(('exchange', 'symbol', 'id', 'side'))
KEY_ENCODER = json.JSONEncoder(separators=(',', ':'))


@lru_cache(maxsize=16384)
def normalized(value):
    # 高重複率價量共用十進位正規化，時間戳記沿用原精度。
    return encode(dec(value))


def canonical_values(row, fields):
    # 每個欄位只取值一次，數值消除格式差異，ID、方向與空值沿用原表示。
    values = []
    for field in fields:
        value = row.get(field, '')
        if field not in TEXT_FIELDS and value != '':
            value = encode(dec(value)) if field=='timestamp' else normalized(value)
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
    pending = []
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
        pending.append((key,value,1,int(row['local_timestamp']),state))
        if len(pending)==2048:
            db.executemany(upsert,pending)
            pending.clear()
            if count%32768==0:
                db.commit()
    db.executemany(upsert,pending)
    db.commit()
    return count,low,high


def compare_trades(db, row):
    # 成交以 ID 比較覆蓋與內容；本機接收時間差只作觀察，不等同純網路延遲。
    for table in ('ours','tardis'):db.execute(f'CREATE INDEX IF NOT EXISTS {table}_key ON {table}(k)')
    shared=db.execute('SELECT count(*) FROM (SELECT DISTINCT k FROM ours INTERSECT SELECT DISTINCT k FROM tardis)').fetchone()[0]
    only_a=db.execute('SELECT count(*) FROM (SELECT DISTINCT k FROM ours EXCEPT SELECT DISTINCT k FROM tardis)').fetchone()[0]
    only_b=db.execute('SELECT count(*) FROM (SELECT DISTINCT k FROM tardis EXCEPT SELECT DISTINCT k FROM ours)').fetchone()[0]
    same=db.execute('SELECT count(*) FROM (SELECT DISTINCT a.k FROM ours a JOIN tardis b ON a.k=b.k AND a.v=b.v)').fetchone()[0]
    mismatches=db.execute('SELECT DISTINCT a.k FROM ours a JOIN tardis b ON a.k=b.k WHERE NOT EXISTS(SELECT 1 FROM tardis c WHERE c.k=a.k AND c.v=a.v) ORDER BY a.k LIMIT 20').fetchall()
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
        # 計數庫僅供本次重算，無須為每一批重寫回滾日誌。
        db.execute('PRAGMA journal_mode=OFF')
        db.execute('PRAGMA synchronous=OFF')
        db.execute('PRAGMA temp_store=FILE')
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
    refs.prepare_many((m,t,s) for _,(m,t,_,s),_ in tasks)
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
