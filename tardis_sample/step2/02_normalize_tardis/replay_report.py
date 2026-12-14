"""將長批次的清單、逐檔計數與完整缺失明細保存在暫存磁碟索引。"""
from collections import Counter
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3

from common.contracts import csv_receipts, source_intervals, digest
from common import LOG, utc
from common.source_coverage import capture_end, expected_sources, DAY_US, MARGIN_US


def frozen_sources(intervals):
    # 相容版摘要只反映本水位已生效的來源，精確對應仍以逐來源區間為準。
    result = {}
    for row in intervals:
        item = result.setdefault(row['exchange'],dict(symbols=[],outputs={}))
        if row['symbol'] not in item['symbols']:
            item['symbols'].append(row['symbol'])
        group = item['outputs'].setdefault(row['type'],[])
        if row['channel'] not in group:
            group.append(row['channel'])
    return result


class ReplayJournal:
    def __init__(self, db):
        # 批次計畫、警告和歷史日期的統計都不隨行情筆數堆在 Python 記憶體。
        # 使用 SQLite 暫存輸入計畫與列數，讓長時間重播的報告可逐項產生。
        self.db = db
        self.selection = {}
        self.root = None
        self.targets = {}
        self.selected = ''
        self.warning_reasons = Counter()
        self.missing = 0
        self.merge_counts = {}
        self.warning_count = 0
        self.source_counts = Counter()
        self.fallback_counts = Counter()
        self.revision_days = set()
        self.source_issues = False
        db.executescript('''
            PRAGMA temp_store=FILE;
            CREATE TABLE runs(path TEXT UNIQUE, started INTEGER, ended INTEGER, manifest TEXT, input TEXT);
            CREATE INDEX run_order ON runs(started,path);
            CREATE TABLE warnings(payload TEXT);
            CREATE TABLE source_counts(scope,run,day,market,symbol,channel,n, PRIMARY KEY(scope,run,day,market,symbol,channel));
            CREATE TABLE time_fallbacks(run,day,market,symbol,target,n, PRIMARY KEY(run,day,market,symbol,target));
            CREATE TABLE late_days(scope,day,market,symbol,target,first_received_us,last_received_us,n,
                                   PRIMARY KEY(scope,day,market,symbol,target));
            CREATE TABLE files(path TEXT PRIMARY KEY, count INTEGER, low INTEGER, high INTEGER);
        ''')

    def append(self, warning):
        # 每個缺失立即寫 log，完整明細串流寫入最終報告。
        # 錯誤明細同時留在工作資料庫，產生最終 JSON 時可逐筆讀出。
        payload = json.dumps(warning, ensure_ascii=False)
        LOG.warning('event=normalization_warning %s', payload)
        self.db.execute('INSERT INTO warnings VALUES (?)', (payload,))
        self.warning_count += 1
        reason = warning.get('reason','unknown')
        self.warning_reasons[reason] += 1
        if reason=='sequence gap' and self.missing is not None:
            a,b = warning.get('first_seq'),warning.get('last_seq')
            self.missing = self.missing+b-a+1 if type(a) is int and type(b) is int and a<=b else None

    def plan(self, runs, *, handover=False):
        # 磁碟排序 manifest，一次只取一份大型 health；相同開始時間依路徑排序。
        # 以 started_us 和路徑決定穩定順序，重播時才解碼當下要用的 manifest。
        for root, manifest in runs:
            start = manifest['started_us']
            self.db.execute('INSERT INTO runs VALUES (?,?,?,?,NULL)', (
                str(root), start, capture_end(manifest), json.dumps(manifest)))
        if handover:
            self.db.execute('CREATE TABLE incoming_files(path TEXT PRIMARY KEY, count INTEGER, low INTEGER, high INTEGER)')
        self.run_order = 'rowid' if handover else 'started,path'
        previous = None
        open_tail = False
        for index,(start,end,payload) in enumerate(self.db.execute('SELECT started,ended,manifest FROM runs ORDER BY started,path')):
            if not handover and index and (previous is None or start < previous):
                raise ValueError('overlapping runs require explicit replica merging; unsupported')
            if not handover and open_tail:
                raise ValueError('cannot establish order after a running archive')
            # 已驗證接收水位只能證明已知的交集，不能充當前一個活動批次的最終右界。
            open_tail = json.loads(payload).get('status')=='running'
            previous = end
        self.db.commit()

    def runs(self):
        # 重播時逐份取回已固定的 manifest，包含採集中批次的封段上限。
        # 按已保存的計畫提取輸入，避免在處理中重新選取封段或改變順序。
        for path, payload in self.db.execute(f'SELECT path,manifest FROM runs ORDER BY {self.run_order}'):
            yield Path(path), json.loads(payload)

    def started(self, root, manifest, mapper):
        # 保存實際開始處理的輸入，即使稍後有不可恢復的輸出錯誤也能追溯。
        # 將來源健康與本次正規化狀態分別記錄，供最後的品質分析使用。
        health = manifest.get('health_at_stop')
        self.source_issues |= (health or {}).get('data_quality') != 'healthy'
        self.current = str(root)
        item = dict(run=str(root), run_id=manifest.get('run_id'), manifest_status=manifest['status'], health=health,
                    archive_identity=manifest.get('archive_identity'), expected_raw_records=manifest.get('raw_records'),
                    capture_end_us_exclusive=manifest.get('capture_end_us_exclusive'), finalized_us=manifest.get('finalized_us'),
                    capture_end_basis=manifest.get('capture_end_basis'),
                    started_us=manifest['started_us'], ended_us=manifest.get('ended_us'),
                    expected_sources=expected_sources(manifest,mapper))
        history = manifest.get('configuration_history',dict(status='legacy_unverified'))
        item.update(archive_id=manifest.get('archive_id',manifest.get('run_id')),cohort_id=manifest.get('cohort_id'),
                    configuration_history=history,as_of_mode=manifest.get('as_of_mode','sealed'),
                    requested_sequence=manifest.get('requested_sequence'),archive_run_id=manifest.get('run_id'))
        if history.get('cohorts') and any(c.get('settings') for c in history['cohorts']):
            item['source_intervals'] = list(source_intervals(manifest,mapper))
            item['expected_sources'] = frozen_sources(item['source_intervals'])
        elif manifest.get('identity'):
            item['identity'] = manifest['identity']
        if 'sealed_through_seq' in manifest:
            item['sealed_through_seq'] = manifest['sealed_through_seq']
            item['live_coverage'] = 'both_worker_watermarks' if manifest.get('capture_mode')=='sealed_workers' else 'legacy_sealed_prefix'
            item['requested_receive_through_us'] = manifest.get('requested_receive_through_us')
            if manifest.get('continuous'):
                item.update(live_coverage='verified_archive',verified_receive_through_us=manifest['verified_receive_through_us'],
                            predecessor=manifest.get('predecessor'))
        if 'history_view' in manifest:
            item.update(history=manifest['history_view'],live_coverage='published_history_and_verified_live_tail')
            self.source_issues |= bool(manifest['history_view']['gap_counts'])
        self.db.execute('UPDATE runs SET input=? WHERE path=?', (json.dumps(item, ensure_ascii=False), str(root)))

    def finish_input(self, root, count, unverified_raw_segments, replay_through_seq):
        # 保存成功解碼的原始筆數，供下游與固定的提交上限分別比較。
        path = str(root)
        item = json.loads(self.db.execute('SELECT input FROM runs WHERE path=?',(path,)).fetchone()[0])
        item['replay_through_seq'] = replay_through_seq
        item['observed_raw_records'] = count
        item['raw_segments_without_archive_receipt'] = unverified_raw_segments
        self.db.execute('UPDATE runs SET input=? WHERE path=?',(json.dumps(item),path))

    def count_source(self, market, symbol, channel, local):
        # 原生收訊依接收日計數，暖機窗口和事件列分母分別保存。
        day = local//DAY_US
        for scope in self.windows(local,day):
            self.source_counts[scope,self.current,day,market,symbol,channel] += 1
        if len(self.source_counts) >= 256:
            self.flush_sources()

    def windows(self, local, day):
        # 接收日的前後兩分鐘可能同時屬於相鄰修訂的統計區間。
        if not self.targets:
            return ('',)
        return [self.targets[d][0] for d in (day-1,day,day+1) if d in self.targets and
                d*DAY_US-MARGIN_US<=local<self.targets[d][1]+MARGIN_US]

    def flush_sources(self):
        # 限制活躍統計大小，跨批或跨 run 的來源以鍵值累積。
        self.db.executemany('INSERT INTO source_counts VALUES(?,?,?,?,?,?,?) ON CONFLICT DO UPDATE SET n=n+excluded.n',
                            ((*key,n) for key,n in self.source_counts.items()))
        self.source_counts.clear()
        self.db.executemany('INSERT INTO time_fallbacks VALUES(?,?,?,?,?,?) ON CONFLICT DO UPDATE SET n=n+excluded.n',
                            ((*key,n) for key,n in self.fallback_counts.items()))
        self.fallback_counts.clear()

    def fallback(self, day, row, target):
        # 只計 mapper 已確認使用接收時鐘的列，跨 run 合併前分別保留來源。
        self.fallback_counts[self.current,day,row['exchange'],row['symbol'],target] += 1
        if len(self.fallback_counts)>=256:
            self.flush_sources()

    def observe_late(self, row, target, start, end):
        # 新收訊越過原事件日的兩分鐘等待期，就登記原日完整重算，而非只追加差額。
        stamp, local = row['timestamp'], row['local_timestamp']
        if start is None or end is None or not start <= local < end+MARGIN_US:
            return
        if self.targets:
            for number in (local//DAY_US-1,local//DAY_US):
                if number in self.targets:
                    name,limit = self.targets[number]
                    if stamp<number*DAY_US<=local<limit+MARGIN_US:
                        self.late_for(name,row,target,number*DAY_US)
            return
        if stamp>=start:
            return
        self.late_for('',row,target,start)

    def late_for(self, scope, row, target, start):
        # 同一筆遲到可以屬於不同修訂水位，計數按請求窗口隔離。
        stamp,local = row['timestamp'],row['local_timestamp']
        cutoff = (stamp//DAY_US+1)*DAY_US if stamp//DAY_US<start//DAY_US else stamp
        if local<cutoff+MARGIN_US:
            return
        day = utc(stamp)
        self.revision_days.add(day)
        self.save_late([(scope,day,row['exchange'],row['symbol'],target,local,local,1)])

    def save_late(self, rows):
        # 同日同來源可由多個 run 或工作批次反覆觀察，保留完整接收範圍。
        self.db.executemany('INSERT INTO late_days VALUES(?,?,?,?,?,?,?,?) ON CONFLICT DO UPDATE SET '
                            'first_received_us=min(first_received_us,excluded.first_received_us),'
                            'last_received_us=max(last_received_us,excluded.last_received_us),n=n+excluded.n', rows)

    def save_counts(self, pending, *, incoming=False):
        # 跨批累加同一 CSV，包括接收次序較晚但事件日較早的行情。
        self.save_file_rows(((path, *stats) for path, stats in pending.items()), incoming)

    def save_file_rows(self, rows, incoming):
        # 共用單程序及分區統計的加總與時間上下界。
        table = 'incoming_files' if incoming else 'files'
        self.db.executemany(f'''INSERT INTO {table} VALUES (?,?,?,?) ON CONFLICT(path) DO UPDATE SET
            count=count+excluded.count, low=min(low,excluded.low), high=max(high,excluded.high)''', rows)

    def import_partition(self, path, incoming):
        # 子程序各自擁有唯一商品，串流併入統計。跨 run 同檔及遲到日須繼續累加。
        with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True)) as source:
            self.save_file_rows(source.execute('SELECT * FROM files'), incoming)
            for table,n in (('source_counts',7),('time_fallbacks',6)):
                args = ','.join('?'*n)
                self.db.executemany(f'INSERT INTO {table} VALUES({args}) ON CONFLICT DO UPDATE SET n=n+excluded.n',
                                    source.execute(f'SELECT * FROM {table}'))
            self.save_late(source.execute('SELECT * FROM late_days'))
            self.revision_days.update(day for day, in source.execute('SELECT DISTINCT day FROM late_days'))

    def sections(self, summary=False):
        # 每個元素是單筆已編碼的 JSON；寫報告與輸出 CLI 摘要都毋須載入全部路徑。
        # 依序產生逐檔計數、來源資訊及警告等報告區段。
        pattern = f'*/*/{self.selected}_*.csv' if self.selected else '*'
        rows = self.db.execute('SELECT path,count FROM files WHERE path GLOB ? ORDER BY rowid',(pattern,))
        yield 'rows', '{', (f'{json.dumps(path)}: {count}' for path, count in rows)
        if not summary:
            if self.root is not None:
                yield 'csv_receipts','{',csv_receipts(self.root,self.db)
            ranges = self.db.execute('SELECT path,low,high FROM files WHERE path GLOB ? ORDER BY rowid',(pattern,))
            yield 'timestamp_ranges', '{', (f'{json.dumps(path)}: [{low}, {high}]' for path, low, high in ranges)
            counts = self.db.execute('SELECT run,day,market,symbol,channel,n FROM source_counts WHERE scope=? ORDER BY run,day,market,symbol,channel',(self.selected,))
            yield 'raw_source_counts', '[', (json.dumps(dict(run=r,receive_date=utc(d*DAY_US),exchange=m,symbol=s,
                                                            channel=c,rows=n)) for r,d,m,s,c,n in counts)
            fallbacks = self.db.execute('SELECT run,day,market,symbol,target,n FROM time_fallbacks WHERE day GLOB ? ORDER BY run,day,market,symbol,target',(self.selected or '*',))
            yield 'receive_time_fallbacks', '[', (json.dumps(dict(run=r,date=d,exchange=m,symbol=s,type=t,rows=n))
                                                  for r,d,m,s,t,n in fallbacks)
            late = self.db.execute('SELECT day,market,symbol,target,last_received_us,n FROM late_days WHERE scope=? ORDER BY day,market,symbol,target',(self.selected,))
            yield 'late_event_days', '[', (json.dumps(dict(date=d,exchange=m,symbol=s,type=t,last_received_us=l,rows=n))
                                           for d,m,s,t,l,n in late)
            inputs = self.db.execute(f'SELECT input FROM runs WHERE input IS NOT NULL ORDER BY {self.run_order}')
            yield 'inputs', '[', (row[0] for row in inputs)
            warnings = self.db.execute('SELECT payload FROM warnings ORDER BY rowid LIMIT ?',(100 if self.warning_count>1000 else -1,))
            yield 'recovery_warnings', '[', (row[0] for row in warnings)

    def dump(self, stream, fields, summary=False):
        # 物件內的大集合以游標逐項寫出，保留既有 JSON 結構。
        # 逐元素處理 JSON 逗號與邊界，讓報告可在有限記憶體中完成。
        stream.write('{')
        space = ' ' if summary else '\n  '
        for index, (key, value) in enumerate(fields.items()):
            stream.write((',' if index else '') + space + json.dumps(key) + ': ')
            json.dump(value, stream, ensure_ascii=False)
        for key, opening, items in self.sections(summary):
            stream.write(',' + space + json.dumps(key) + ': ' + opening)
            for index, item in enumerate(items):
                stream.write((',' if index else '') + space + item)
            stream.write('}' if opening == '{' else ']')
        stream.write('}\n' if summary else '\n}\n')

    def details(self, path):
        # 明細由暫存庫串流寫出，摘要保存所有原因計數、缺失數量和可核對摘要。
        target = path.with_name('recovery_warnings.jsonl')
        temp = target.with_suffix('.tmp')
        with temp.open('w',encoding='utf-8') as f:
            for payload, in self.db.execute('SELECT payload FROM warnings ORDER BY rowid'):
                f.write(payload+'\n')
            f.flush()
            os.fsync(f.fileno())
        os.replace(temp,target)
        return dict(path=target.name,rows=self.warning_count,sha256=digest(target),reasons=dict(self.warning_reasons),
                    missing_sequence_records=self.missing,inline_examples=100)

    def publish(self, path, report):
        # 先完整寫至同目錄暫存檔，再原子發布報告。
        # fsync 確認內容落盤後才執行 replace，寫入中途失敗時仍能讀到舊報告。
        self.root = path.parent
        if self.warning_count>1000:
            report = dict(report,warning_detail=self.details(path))
        temporary = path.with_suffix('.json.tmp')
        with temporary.open('w', encoding='utf-8') as stream:
            self.dump(stream, report)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
