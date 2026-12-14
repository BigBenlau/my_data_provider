"""依事件時間選擇本地及參考輸入，保留每個 UTC 日兩側來源的覆蓋證據。"""
from collections import Counter, defaultdict
from contextlib import closing
from functools import cache
import json
from operator import itemgetter
from pathlib import Path
import sqlite3

from common import utc
from common.source_coverage import DAY_US, MARGIN_US, capture_end


def days(start, end):
    # 含起點、不含終點；跨數日時，每天獨立計數。
    return range(start//DAY_US, (end-1)//DAY_US+1) if start < end else ()


def union(intervals):
    # 合併交疊的設定生效區間，兩個 run 共同啟用的部分只比較一次。
    merged = []
    for low, high in sorted(intervals):
        if low >= high:
            continue
        if merged and low <= merged[-1][1]:
            merged[-1][1] = max(high,merged[-1][1])
        else:
            merged.append([low,high])
    return merged


def report_version(root):
    # 原子替換後 inode 會改變；缺報告的舊資料也固定其初始狀態。
    try:
        return signature(Path(root)/'normalization_report.json')
    except FileNotFoundError:
        return None


def verify_report(root, version):
    # 發布前再次查驗，讀取過程換版的批次須重新開始。
    if report_version(root) != version:
        raise ValueError(f'normalization report changed during comparison: {root}')


def normalization(root, required=False):
    # 有報告時只接受明確完成的批次；排程可要求每份輸入都有正式報告。
    path = Path(root)/'normalization_report.json'
    try:
        report = json.loads(path.read_bytes())
    except FileNotFoundError:
        if required:
            raise ValueError(f'normalization report required: {path}')
        return {}
    if not isinstance(report,dict) or report.get('status') not in ('complete','completed_with_warnings'):
        status = report.get('status') if isinstance(report,dict) else None
        raise ValueError(f'normalization incomplete or unknown status {status!r}: {path}')
    return report


def upstream_summary(report, root):
    # 以警告類型和原始序號計量，成功走冷盤與真正缺序分開統計。
    if not report:
        return dict(status='legacy_unverified',root=str(root))
    keys = ('run','run_id','archive_id','cohort_id','manifest_status','started_us','ended_us','capture_end_us_exclusive','finalized_us',
            'capture_end_basis','archive_identity','sealed_through_seq','replay_through_seq','requested_receive_through_us',
            'configuration_history','verified_receive_through_us','source_intervals','as_of_mode','history',
            'expected_raw_records','observed_raw_records','raw_segments_without_archive_receipt','live_coverage')
    warnings = report.get('recovery_warnings')
    counts = Counter()
    missing = 0 if warnings is not None else None
    for warning in warnings or ():
        reason = warning.get('reason','unknown')
        counts[reason] += 1
        if reason=='sequence gap' and missing is not None:
            a,b = warning.get('first_seq'),warning.get('last_seq')
            missing = missing+b-a+1 if type(a) is int and type(b) is int and a<=b else None
    detail = report.get('warning_detail')
    if detail:
        from common.contracts import digest
        path = Path(root)/'recovery_warnings.jsonl'
        if detail['path']!=path.name or digest(path)!=detail['sha256'] or detail['rows']!=report['warning_count']:
            raise ValueError('warning sidecar mismatch')
        counts,missing = detail['reasons'],detail['missing_sequence_records']
    warning_count = report.get('warning_count',len(warnings) if isinstance(warnings,list) else None)
    return dict(status=report['status'],root=str(root),contract_version=report.get('contract_version'),
                csv_integrity='receipts' if 'csv_receipts' in report else 'legacy_unverified',
                quality=report.get('quality',{}),mapper_reference=report.get('mapper_reference'),warning_count=warning_count,data_quality=report.get('data_quality'),
                utc_date=report.get('utc_date'),receive_margin_us=report.get('receive_margin_us'),
                start_us=report.get('start_us'),end_us_exclusive=report.get('end_us'),raw_records=report.get('raw_records'),
                warning_reasons=dict(counts),warning_detail=detail,missing_sequence_records=missing,mapper_issues=report.get('mapper_issues'),
                inputs=[{k:v[k] for k in keys if k in v} for v in report.get('inputs',[])])


class CsvIdentityError(ValueError):
    """CSV 身分、格式或交付收據不符，保留舊例外介面。"""
    def __init__(self, detail):
        # 結構化診斷可跨參考索引快取以及差異匯出共用。
        self.detail = detail
        super().__init__(f'CSV input mismatch: {detail}')


class Scope:
    def __init__(self, report, own, ref, start, end):
        # 將啟用時間與來源按商品及目標表保存，不因應有商品完全漏收而縮小分母。
        self.sources = defaultdict(set)
        self.dependencies = defaultdict(list)
        self.spans = defaultdict(list)
        self.counts = defaultdict(list)
        self.report = report
        self.fallbacks = defaultdict(list)
        for v in report.get('receive_time_fallbacks',[]):
            self.fallbacks[v['exchange'],v['type'],v['date'],v['symbol']].append(v)
        low, high = report.get('start_us'), report.get('end_us')
        self.start = max(start, low) if low is not None else start
        self.end = min(end, high) if high is not None else end
        if self.start >= self.end:
            raise ValueError('no overlap between requested and normalized event windows')
        unknown = []
        inputs = report.get('inputs',[])
        for item in inputs:
            span = self.span(item)
            if 'source_intervals' in item:
                self.register(item['source_intervals'])
                continue
            if not item.get('expected_sources'):
                unknown.append(span)
            for market, data in item.get('expected_sources',{}).items():
                for symbol in data['symbols']:
                    for target, channels in data['outputs'].items():
                        key = market,target,symbol
                        self.spans[key].append(span)
                        self.sources[key].update(channels)
        self.basis = ('configured' if inputs and not unknown else
                      'partially_configured' if self.spans else 'observed_instruments_only')
        if not inputs or unknown:
            pairs = {(m,s) for m,_,_,s in own}
            for m,t,_,s in own.keys() | ref.keys():
                if (m,s) in pairs:
                    self.spans[m,t,s].extend(unknown or [(self.start,self.end)])
        for item in report.get('raw_source_counts',[]):
            self.counts[item['exchange'],item['symbol'],item['channel']].append(item)
        self.observed_bounds(report)

    def observed_bounds(self,report):
        # 僅向外延伸實際首末事件，不填補中途停採的區間。
        for rel, (first,last) in report.get('timestamp_ranges',{}).items():
            m,t,name = Path(rel).parts
            symbol = name.split('_',1)[1].removesuffix('.csv')
            # 比 run 啟動更早的真實事件亦有本地證據；不擴張到整個尚未收集的日期。
            key = m,t,symbol
            intervals = self.spans[key]
            if not intervals:
                intervals.append((first,last+1))
                continue
            earliest = min(a for a,_ in intervals)
            latest = max(b for _,b in intervals)
            if first < earliest:
                intervals.append((first,min(earliest,last+1)))
            if last >= latest:
                intervals.append((max(first,latest),last+1))

    def register(self, intervals):
        # 必要的快照與增量取交集，替代成交或提供部分欄位者取聯集並列明有效欄位。
        required = defaultdict(lambda:defaultdict(list))
        for row in intervals:
            key = row['exchange'],row['type'],row['symbol']
            self.dependencies[key].append(row)
            channel = row['channel']
            self.sources[key].add(channel)
            span = row['from_us'],row['to_us_exclusive']
            if row['role']=='required' and row['type']=='quotes' and key[0].startswith('binance'):
                required[key]['snapshot' if channel=='depthSnapshot' else 'delta'].append(span)
            else:
                self.spans[key].append(span)
        for key,sides in required.items():
            self.spans[key].extend((max(a,c),min(b,d)) for a,b in union(sides['delta'])
                                   for c,d in union(sides['snapshot']) if max(a,c)<min(b,d))

    def span(self, item):
        # stopped 的 ended_us 包含最後接收時刻；舊版報告缺界線時沿用要求窗口。
        low, high = item.get('started_us'), capture_end(item)
        return (self.start if low is None else low, self.end if high is None else high)

    def intervals(self, key, start, end):
        # 每個商品只比較其設定生效的交集，保留中途停收再啟用的空檔。
        return union((max(self.start,start,a),min(self.end,end,b)) for a,b in self.spans[key])

    def evidence(self, key, spans):
        # 原生計數的單位是原始接收日，與事件窗內的 CSV 筆數分別記載。
        market,_,symbol = key
        dates = {utc(day*DAY_US) for a,b in spans for day in days(a-MARGIN_US,b+MARGIN_US)}
        channels = sorted(self.sources[key])
        return channels, [v for c in channels for v in self.counts[market,symbol,c] if v['receive_date'] in dates]


def signature(path):
    # 替換或追加的檔案均須重新掃描；讀取前後核對同一版本。
    st = path.stat()
    return f'{st.st_dev}/{st.st_ino}/{st.st_size}/{st.st_mtime_ns}/{st.st_ctime_ns}'


class References:
    def __init__(self, files, cache, read_csv, schemas, *, time_fields=('timestamp', 'local_timestamp')):
        # 快取每個已掃描檔案實際含有的事件日，之後能發現延遲數天才出現的列。
        self.files, self.cache, self.read_csv, self.schemas = files,cache,read_csv,schemas
        self.time_values = itemgetter(*time_fields)
        self.by_series = defaultdict(list)
        for (m,t,d,s),path in files.items():
            self.by_series[m,t,s].append((d,path))
        self.events = {}
        self.metrics = dict(hits=0,scanned=0)
        self.pending = []
        self.signatures = {}
        self.invalid = {}
        self.unknown_event_days = {}
        self.late = defaultdict(set)
        with closing(sqlite3.connect(cache,timeout=60)) as db:
            db.execute('CREATE TABLE IF NOT EXISTS event_files_v6(path TEXT PRIMARY KEY, signature TEXT, summary TEXT)')

    def scan(self, db, path, target):
        # 同一份 gzip 只需建一次日期索引，空檔仍可提供名義接收日的覆蓋資訊。
        sig = signature(path)
        name = str(path.absolute())
        row = db.execute('SELECT summary FROM event_files_v6 WHERE path=? AND signature=?',(name,sig)).fetchone()
        self.signatures[path] = sig
        if row:
            self.metrics['hits'] += 1
            summary,error,unknown = json.loads(row[0])
            if error:
                self.invalid[path] = error
            if unknown:
                self.unknown_event_days[path] = True
            return summary
        summary = {}

        @cache
        def day_name(number):
            # 同一檔內的每個 UTC 日只轉一次字串，跨日事件及遲到接收日各自分組。
            return utc(number * DAY_US)

        def record_error(detail, row):
            # 錯誤身分列只用時間歸屬受影響日期；連日期也無法辨認時隔離該商品的同類型資料。
            self.invalid.setdefault(path,dict(detail,side='tardis'))
            try:
                day = utc(int(row.get('timestamp')))
                summary.setdefault(day,{})
            except (ValueError,TypeError,OSError,OverflowError):
                self.unknown_event_days[path] = True
        # 表頭與身分由讀取器核對，事件日索引只取兩個時間欄。
        for item in self.read_csv(path,self.schemas[target],invalid=record_error):
            stamp, local = self.time_values(item)
            stamp, local = int(stamp), int(local)
            day = stamp//DAY_US
            key = day_name(day)
            receipts = summary.setdefault(key,{})
            if local-stamp>=MARGIN_US and (local//DAY_US==day or local>=(day+1)*DAY_US+MARGIN_US):
                received_day = day_name(local // DAY_US)
                a,b,t = receipts.get(received_day,(local,local,stamp))
                receipts[received_day] = [min(a,local),max(b,local),min(t,stamp)]
        if signature(path) != sig:
            raise ValueError(f'reference changed while indexing: {path}')
        self.metrics['scanned'] += 1
        self.pending.append((name,sig,json.dumps([summary,self.invalid.get(path),path in self.unknown_event_days])))
        if len(self.pending)>=128:
            self.save(db)
        return summary

    def save(self, db):
        # 讀取壓縮檔時不占用共用索引寫鎖，只將已驗證的摘要分批提交。
        if self.pending:
            with db:
                db.executemany('INSERT OR REPLACE INTO event_files_v6 VALUES(?,?,?)',self.pending)
            self.pending.clear()

    def prepare_many(self, series):
        # 整批共用一條連線；不同作業透過路徑、實體版號及相同驗證規則重用快取。
        with closing(sqlite3.connect(self.cache,timeout=60)) as db:
            for key in series:
                if key not in self.events:
                    self.prepare_one(db,key)
            self.save(db)

    def prepare(self, series):
        # 保留單一商品匯出和歷史修訂所用的介面。
        if series not in self.events:
            self.prepare_many([series])

    def prepare_one(self, db, series):
        # 以檔內實際的 timestamp 路由，保留所有不確定的事件日與跨日遲到。
        by_day = defaultdict(list)
        for _,path in self.by_series[series]:
            summary = self.scan(db,path,series[1])
            if path in self.unknown_event_days:
                by_day[None].append(path)
            for day,receipts in summary.items():
                by_day[day].append(path)
                for received_day,(first,last,earliest) in receipts.items():
                    self.late[received_day].add((day,first,last,earliest,series))
        self.events[series] = by_day

    def selection(self, key, spans):
        # 相鄰缺檔明列為覆蓋未定；檔內落在本事件日的遠期遲到列仍納入。
        m,t,d,s = key
        series = m,t,s
        self.prepare(series)
        present = self.events[series].get(d,[]) + self.events[series].get(None,[])
        nominal = self.files.get(key)
        paths = sorted(set(present) | ({nominal} if nominal else set()))
        required = {utc(n*DAY_US) for low,high in spans for n in days(low-MARGIN_US,high+MARGIN_US)}
        for path in paths:
            if path in self.invalid:
                raise CsvIdentityError(self.invalid[path])
        missing = sorted(day for day in required if (m,t,day,s) not in self.files)
        return paths, missing
