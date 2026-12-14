"""第 02 階段共用的離線重播、版本追蹤、價位索引與 CSV 輸出。"""
from collections import Counter, OrderedDict
from contextlib import closing, ExitStack, contextmanager
import fcntl
import csv
import hashlib
import heapq
from datetime import datetime, timezone
from functools import lru_cache
from importlib import import_module
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import sqlite3
import sys
from common import SCHEMAS, LOG, STEP2_ROOT, atomic_json, dec, encode
from common.raw_reader import read_runs, check_count
from common.segments import utc_day
from common.source_coverage import DAY_US, MARGIN_US
from .books.binance import BinanceBooks
from .binance_workers import BinanceWorkers, OrderedReplayRequired
from .books.bybit import BybitBooks
from .books.pending import PendingBooks
from .handover import merge_outputs
from .replay_input import RunReader, plan_archive
from .replay_report import ReplayJournal

COMMIT = '4e98c599026c2b40c36dbee9679fe03d830dddef'
REFERENCE_MAPPER = {'binance': 'binance', 'bybit': 'bybit', 'okx': 'okex', 'coinbase': 'coinbase', 'upbit': 'upbit'}
DEFAULT_BATCH_SIZE = 4096


def reference_metadata(family):
    # 記下實際使用的原碼版本與本地檔案雜湊，離線重播不需連線。
    # 回傳的版本資訊隨正規化報告保存，供日後比對同一批 raw 的重播環境。
    root = Path(__file__).parent
    paths = [f'src/mappers/{REFERENCE_MAPPER[family]}.ts', 'src/mappers/mapper.ts',
             'src/computable/booksnapshot.ts', 'src/orderbook.ts']
    if family in ('upbit', 'coinbase'):
        paths.append('src/handy.ts')
    commit = COMMIT
    sources = {Path(p).name: {'url': f'https://github.com/tardis-dev/tardis-node/blob/{commit}/{p}',
                              'sha256': digest(root / 'reference' / Path(p).name)} for p in paths}
    local = [root / '02_normalize_tardis.py', root / 'normalization.py', root / 'replay_cli.py',
             root / 'handover.py', *(root / 'books').glob('*.py'), root / 'replay_input.py', root / 'replay_report.py', root / 'history_input.py',
             root / 'mappers' / f'{family}.py',
             *(STEP2_ROOT / 'common').glob('*.py')]
    if family == 'binance':
        local.append(root / 'binance_workers.py')
    else:
        local.append(root / 'market_mapping.py')
    return {'commit': commit, 'reviewed_on': '2026-12-14', 'sources': sources,
            'reviewed_upstream_commit': '57970f89d196c890f5b5ce55eda1cca0b20b1c3b',
            'comparison_notes': str((root / 'reference' / 'README.md').relative_to(STEP2_ROOT)),
            'policy': 'tardis_mapping_with_strict_local_book_checks',
            'implementation_sha256': {str(p.relative_to(STEP2_ROOT)): digest(p) for p in sorted(local)}}


def digest(path):
    # 以完整檔案位元組核對版本。
    # 回傳 SHA-256 十六進位字串，註解或其他位元組變更也會反映在報告中。
    return hashlib.sha256(path.read_bytes()).hexdigest()


class BookError(ValueError):
    """訂單簿無法可靠接合或已超出已知快照範圍。"""


class Side:
    def __init__(self, bid):
        # 買盤反向儲存價位，使兩側都能用最小堆積取得最佳價。
        # 字典保存每個價位的最新數量，堆積只負責快速定位最佳價。
        self.values = {}
        self.heap = []
        self.sign = -1 if bid else 1

    def apply(self, levels, undo=None):
        # 每檔數量都是絕對值，零數量刪除該價位。
        # 非零數量覆寫該價位；堆積中殘留的已刪價位會在取最佳價時清理。
        for price, amount in levels:
            price, amount = dec(price), dec(amount)
            if undo is not None:
                undo.append((price,self.values.get(price)))
            if amount == 0:
                self.values.pop(price, None)
            else:
                if price not in self.values:
                    heapq.heappush(self.heap, self.sign * price)
                self.values[price] = amount
        if len(self.heap) > 2 * len(self.values) + 1000:
            self.heap = [self.sign * price for price in self.values]
            heapq.heapify(self.heap)

    def best(self):
        # 延遲清除已從價位字典刪除的堆積項目。
        # 從堆頂找到仍在字典的價位，回傳其價格與最新絕對數量。
        while self.heap and self.sign * self.heap[0] not in self.values:
            heapq.heappop(self.heap)
        if not self.heap:
            raise BookError('empty_side')
        price = self.sign * self.heap[0]
        return price, self.values[price]


class Output:
    def __init__(self, root, types, journal, *, incoming=False):
        # 限制同時開啟的檔案數，每家只建立其市場支援的表格。
        # writer 追蹤輸出檔、待提交的逐檔統計和允許的輸出表種類。
        self.root = root
        self.types = types
        self.open = OrderedDict()
        self.groups = OrderedDict()
        self.pending = {}
        self.total = 0
        self.journal = journal
        self.incoming = incoming

    def ensure(self, market, symbol, day):
        # 先建立當日表頭，讓有採集來源但未發生清算的日期仍有清算檔案。
        # 同一市場與商品在同一天只初始化一次，之後資料追加到既有表頭下方。
        key = market, symbol, day
        if key in self.groups:
            self.groups.move_to_end(key)
            return
        for target in self.types[market]:
            rel = f'{market}/{target}/{day}_{symbol}.csv'
            path = self.root / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            try:
                handle = path.open('x', newline='', encoding='utf-8')
            except FileExistsError:
                continue
            with handle:
                csv.writer(handle).writerow(SCHEMAS[target])
        self.groups[key] = None
        if len(self.groups) > 128:
            self.groups.popitem(last=False)

    def write(self, target, row, day):
        # 依事件時間分檔，保留十進位精度，並分別記下最早及最晚時間。
        # CSV 的日期由 timestamp 決定，local_timestamp 仍保存原始接收微秒。
        market, symbol = row['exchange'], row['symbol']
        timestamp = row['timestamp']
        self.ensure(market, symbol, day)
        rel = f'{market}/{target}/{day}_{symbol}.csv'
        if rel not in self.open:
            if len(self.open) >= 40:
                self.open.popitem(last=False)[1][0].close()
            handle = (self.root / rel).open('a', newline='', encoding='utf-8')
            self.open[rel] = handle, csv.writer(handle)
        self.open.move_to_end(rel)
        self.open[rel][1].writerow([encode(row.get(k)) for k in SCHEMAS[target]])
        count, low, high = self.pending.get(rel, (0, timestamp, timestamp))
        self.pending[rel] = count + 1, min(low, timestamp), max(high, timestamp)
        self.total += 1
        if len(self.pending) >= 128:
            self.flush_counts()

    def flush_counts(self):
        # 將已用完的逐檔統計寫到磁碟；活躍簿及成交去重由 mapper 獨立保留。
        # 提交當前逐檔統計後清空待寫集合，跨日遲到列仍可併回同一路徑。
        self.journal.save_counts(self.pending, incoming=self.incoming)
        self.pending.clear()

    def close(self):
        # 將所有剩餘輸出緩衝寫入磁碟。
        # 即使某檔關閉失敗也嘗試收尾其餘檔案，讓呼叫端能回報輸出錯誤。
        error = None
        while self.open:
            handle, _ = self.open.popitem()[1]
            try:
                handle.close()
            except OSError as exc:
                error = exc
        self.flush_counts()
        if error:
            raise error


def check_markets(markets, mapper):
    # 在建立輸出前拒絕混用不同交易所的批次。
    # 以 mapper 支援的市場清單作核對，例如同一家現貨與永續可共用入口。
    foreign = set(markets).difference(mapper.types)
    if foreign:
        raise ValueError(f'{mapper.family.capitalize()} only: unexpected markets {sorted(foreign)}')


def in_window(timestamp, start, end):
    # 採用左閉右開的事件時間窗，窗前行情仍參與狀態重建。
    # 恰等於 start 的列會輸出，恰等於 end 的列留給下一個相鄰時間窗。
    return (start is None or start <= timestamp) and (end is None or timestamp < end)


@lru_cache(maxsize=128)
def format_day(day):
    # 同一 UTC 日的檔名只格式化一次，保留原有年份格式。
    return day.strftime('%Y-%m-%d')


def replay_day(us):
    # 沿用原來的微秒換算與可接受的日期範圍，包括跨午夜的接收與事件時間。
    return format_day(datetime.fromtimestamp(us / 1e6, timezone.utc).date())


def replay_run(root, manifest, mapper, writer, options, report, workers=None):
    # 每批只提交去重及報告索引，保留兩批邊界上的有效行情狀態。
    # 同一輸入批次的書簿與 ticker 持續暖機，時間窗只影響最後是否寫列。
    recover, start, end, batch_size = options
    journal = writer.journal
    journal.started(root, manifest, mapper)
    if mapper.family == 'binance':
        mapper.trades.bind(root,manifest.get('run_id'),writer.incoming,journal.append)
    mapper.reset()
    reader = RunReader(root, manifest, mapper.db, journal, mapper.reset, recover, batch_size, mapper.invalidate_source)
    if mapper.family=='bybit':
        engine = BybitBooks(mapper,reader,lambda rows:write_rows(rows,writer,reader,start,end))
    elif mapper.family=='binance':
        engine = BinanceBooks(mapper,reader)
    else:
        engine = PendingBooks(mapper,reader) if mapper.family in ('okx','coinbase') else mapper
    if engine is not mapper:
        reader.reset, reader.invalidate_source = engine.reset, engine.invalidate
    mapper.on_invalid = reader.invalid_payload
    try:
        if workers is None:
            count = consume_run(reader, engine, writer, start, end, batch_size, report)
        else:
            count = workers.consume(reader, mapper, writer, start, end, batch_size, report)
        engine.reset()
    finally:
        mapper.on_invalid = None
        if isinstance(engine,BinanceBooks):
            mapper.defer_depth = None
    check_count(root, manifest, count, True, journal)
    bound = manifest.get('sealed_through_seq',reader.committed)
    if bound is None and manifest['status'] == 'stopped':
        bound = manifest.get('raw_records')
    journal.finish_input(root,count,reader.unverified_raw_segments,bound)
    writer.journal.flush_sources()
    writer.flush_counts()
    mapper.db.commit()
    journal.db.commit()
    LOG.info('event=normalization_run_complete run=%s raw_records=%s', root, count)


def consume_run(reader, mapper, writer, start, end, batch_size, report):
    # 逐筆消費，每批清空統計暫存；產生器關閉時釋放檔案與 SQLite 讀取游標。
    # 把每筆記錄交給 mapper，定期提交統計及進度，避免整個 run 累積於記憶體。
    count = 0
    with closing(reader.records()) as records:
        for record in records:
            consume_record(record, mapper, writer, reader, start, end)
            count += 1
            report['raw_records'] += 1
            if count % batch_size == 0:
                writer.flush_counts()
                reader.db.commit()
                writer.journal.db.commit()
            if count % 100000 == 0:
                LOG.info('event=normalization_progress run=%s raw_records=%s csv_rows=%s', reader.root, count, writer.total)
    return count


def mapped_rows(mapper, record, reader):
    # 僅攔截原生解析或映射錯誤，寫 CSV 及資料庫失敗仍交給上層停止發布。
    try:
        yield from mapper.consume(record)
    except (KeyError, TypeError, ValueError, IndexError, AttributeError, OverflowError) as exc:
        reader.record_issue('invalid mapper input',record,**reader.position,detail=str(exc))


def consume_record(record, mapper, writer, reader, start, end):
    # 跨市場的批次仍是輸入配置錯誤；行情缺欄逐筆記錄，輸出錯誤則向上回報。
    # 只有映射後的事件時間落在指定窗口內才交給 writer。
    market, symbol = record['exchange'], record['symbol']
    source_mapper = getattr(mapper,'mapper',mapper)
    if (record.get('history_trade_evidence') and market in ('okex','okex-swap') and record['channel']=='trades'
            and (reader.manifest.get('history_snapshot') or reader.manifest.get('history_view'))):
        source_mapper.issues['historical_trade_overlap_unresolved'] += 1
        return
    if market and market not in source_mapper.types:
        check_markets([market], source_mapper)
    local = record['local_timestamp']
    if symbol and market and in_window(local, start, end):
        try:
            local_day = replay_day(local)
        except (OverflowError, ValueError, OSError) as exc:
            reader.record_issue('invalid local_timestamp',record,**reader.position,detail=str(exc))
            return
        writer.ensure(market, symbol, local_day)
    if market and symbol and record['kind'] in ('rest','ws','message','data'):
        if in_window(local, start-MARGIN_US if start is not None else None, end+MARGIN_US if end is not None else None):
            writer.journal.count_source(market,symbol,record['channel'],local)
    write_rows(mapped_rows(mapper,record,reader),writer,reader,start,end)


def write_rows(rows, writer, reader, start, end):
    # 即時列與已驗證的深度重排列共用事件窗、時鐘來源及 CSV 發布規則。
    for target,row in rows:
        try:
            writer.journal.observe_late(row, target, start, end)
        except (ValueError, OSError, OverflowError) as exc:
            reader.issue('invalid event timestamp', **reader.position, detail=str(exc))
            continue
        if in_window(row['timestamp'], start, end):
            try:
                event_day = replay_day(row['timestamp'])
            except (OverflowError, ValueError, OSError) as exc:
                reader.issue('invalid event timestamp', **reader.position, detail=str(exc))
                continue
            if row.get('receive_time_fallback'):
                writer.journal.fallback(event_day,row,target)
            writer.write(target, row, event_day)


def time_window(start, end, day):
    # 省略兩端表示全量，單側限制及 UTC 日期維持原有事件時間語義。
    # 把日期換算成相鄰 UTC 午夜的微秒邊界，供所有市場使用同一個篩選條件。
    if day is not None:
        if start is not None or end is not None:
            raise ValueError('choose --date or an explicit time window')
        midnight = datetime.strptime(utc_day(day), '%Y-%m-%d').replace(tzinfo=timezone.utc)
        start = int(midnight.timestamp()) * 1_000_000
        end = start + 86_400_000_000
    if start is not None and end is not None and start >= end:
        raise ValueError('invalid interval')
    return start, end


def invalid_payload(mapper, record, exc, item=None):
    # mapper 可單獨使用；正式重播另將每個損壞成員的實際錯誤送進來源日誌。
    # 把異常計入 mapper 的品質統計，若重播已掛上回報函式則記下來源位置。
    mapper.issues['invalid_payload'] += 1
    handler = getattr(mapper, 'on_invalid', None)
    if handler is not None:
        handler(record, exc, item)


def checked_runs(source, mapper_class, recover, journal, day, end):
    # 建立輸出前拒絕錯誤交易所，也保留採集鎖和即時封段檢查。
    # 逐個載入 manifest，先核對各 run 的市場與可重播範圍才交給處理迴圈。
    for candidate in run_roots(Path(source)):
        # 已發布歷史至少要凍結到切點，明確序號早於切點則由歷史驗證拒絕。
        minimum = end+MARGIN_US if end is not None else None
        view = candidate/'history/view.json'
        if minimum is not None and view.is_file() and journal.selection.get('as_of_seq') is None:
            minimum = max(minimum,json.loads(view.read_bytes())['cut']['through_us'])
        root, manifest = next(read_runs(candidate.resolve(), recover, journal, day, through_us=minimum,
                                        **journal.selection))
        markets = manifest.get('config', {}).get('markets', [manifest['exchange']] if 'exchange' in manifest else [])
        check_markets(markets, mapper_class)
        plan_archive(root,manifest)
        if (root/'history').is_symlink() or (root/'history'/'view.json').is_file():
            from .history_input import history_runs
            yield from history_runs(root,manifest)
        else:
            yield root, manifest


def run_roots(source):
    # 根目錄也可直接是一個 run；多批次的路徑逐一加入磁碟計畫。
    # 從 manifest 的所在目錄辨認批次，免由目錄名稱推猜市場或時間。
    if (source / 'manifest.json').is_file():
        yield source
        return
    found = False
    if source.is_dir():
        with os.scandir(source) as entries:
            for entry in entries:
                root = Path(entry.path)
                if entry.is_dir() and (root / 'manifest.json').is_file():
                    found = True
                    yield root
    if not found:
        raise ValueError(f'no collector runs found: {source}')


def plan_inputs(journal, mapper, source, previous, recover, day, end):
    # 只有明確指定交接的兩份 manifest 可以重疊；各自保留既有的採集鎖與封段檢查。
    if previous is None:
        journal.plan(checked_runs(source, mapper, recover, journal, day, end))
        return None
    roots = [Path(p).resolve() for p in (previous, source)]
    if roots[0] == roots[1] or not all((p / 'manifest.json').is_file() for p in roots):
        raise ValueError('handover requires two distinct exchange run directories containing manifest.json')
    if any((p/'history').is_symlink() or (p/'history'/'view.json').is_file() for p in roots):
        raise ValueError('published history already includes the handover; use its merged input directly')
    runs = [next(checked_runs(p, mapper, recover, journal, day, end)) for p in roots]
    old, new = (manifest for _, manifest in runs)
    if old['status'] == 'running' or old['started_us'] > new['started_us']:
        raise ValueError('--previous-input must be the stopped, earlier run')
    journal.plan(runs, handover=True)
    return dict(previous=str(roots[0]), current=str(roots[1]), policy='pair_equal_csv_rows',
                ignored_field='local_timestamp', preferred_copy='previous', matched_rows=0)


def selection(source, previous, mode, seq):
    # 指定正式序號須唯一定位歸檔，不允許多個命名空間共用序號。
    if mode not in (None,'first-ready','latest') or (mode is not None and seq is not None):
        raise ValueError('invalid or conflicting as-of options')
    if seq is not None and (type(seq)!=int or seq<1 or previous or not (Path(source)/'manifest.json').is_file()):
        raise ValueError('--as-of-seq requires a positive verified sequence in one continuous archive')
    return dict(as_of=mode,as_of_seq=seq)


def replay(mapper_class, source, output, recover=False, start=None, end=None, day=None, *, batch_size=DEFAULT_BATCH_SIZE, result='full', previous_input=None, binance_workers=1, as_of=None, as_of_seq=None, _frozen=None, _revision=False, _warnings=()):
    # 使用磁碟暫存索引；只有需要完整回傳物件的 Python 呼叫端載入最終 JSON。
    # 配置 writer、mapper 與重播報告共用的工作資料庫，完成後釋放暫存資源。
    requested_window = recover, start, end, day
    start, end = time_window(start, end, day)
    if batch_size < 1:
        raise ValueError('batch size must be positive')
    if binance_workers < 1 or (binance_workers > 1 and mapper_class.family != 'binance'):
        raise ValueError('binance_workers must be positive and applies only to Binance')
    with closing(sqlite3.connect('')) as scratch:
        journal = ReplayJournal(scratch)
        if _frozen is None:
            journal.selection = selection(source,previous_input,as_of,as_of_seq)
            merge = plan_inputs(journal, mapper_class, source, previous_input, recover, day, end)
        else:
            source_runs, merge = _frozen
            journal.plan(source_runs(), handover=bool(merge))
            merge = dict(merge) if merge else None
            for warning in _warnings:
                journal.append(warning)
        output = Path(output)
        report = dict(contract_version=1,status='running', family=mapper_class.family, mapper_reference=reference_metadata(mapper_class.family),
                      source_limitations=mapper_class.limitations, raw_records=0, utc_date=day, start_us=start, end_us=end,
                      receive_margin_us=MARGIN_US, partition_time='message_timestamp_with_mapper_fallback',
                      note='Replay completion and source coverage are assessed separately. See inputs and source_limitations.')
        if merge:
            report['run_merge'] = merge
        if mapper_class.family == 'binance':
            report['binance_workers'] = binance_workers
        output.mkdir(parents=True, exist_ok=False)
        path = output / 'normalization_report.json'
        atomic_json(path, dict(report, inputs=[], recovery_warnings=[]))
        LOG.info('event=normalization_started exchange=%s pid=%s input=%s output=%s', mapper_class.family, os.getpid(), source, output)
        writer = Output(output, mapper_class.types, journal)
        plan = (journal.runs, dict(merge) if merge else None)
        initial_warnings = journal.warning_count
        try:
            process_runs(mapper_class, writer, (recover, start, end, batch_size), report, path, None if _revision else plan)
        except OrderedReplayRequired:
            warnings = (json.loads(v) for v, in scratch.execute('SELECT payload FROM warnings ORDER BY rowid LIMIT ?', (initial_warnings,)))
            return retry_in_order(mapper_class, output, requested_window, batch_size, result, plan, _revision, warnings)
        fields = {key: report[key] for key in ('status', 'data_quality')}
        if result == 'console':
            journal.dump(sys.stdout, fields, summary=True)
        if result == 'full':
            with path.open(encoding='utf-8') as stream:
                return json.load(stream)
        return dict(fields, raw_records=report['raw_records'], csv_rows=writer.total, output=str(output))


def retry_in_order(mapper_class, output, window, batch_size, result, plan, revision, warnings):
    # 罕見的跨商品重置須在精確序號生效。在全新目錄以原封段上限重播成功後才替換此次失敗輸出。
    LOG.warning('event=normalization_retry_ordered output=%s reason=global_mapper_reset', output)
    with TemporaryDirectory(dir=output.parent) as staging:
        retry = Path(staging) / 'ordered'
        recovered = replay(mapper_class, None, retry, *window, batch_size=batch_size, result=result,
                           _frozen=plan, _revision=revision, _warnings=warnings)
        previous = Path(staging) / 'incomplete'
        output.rename(previous)
        try:
            retry.rename(output)
        except OSError:
            previous.rename(output)
            raise
        if result != 'full':
            recovered['output'] = str(output)
        return recovered


@contextmanager
def pinned_archive(root, manifest):
    # 保持實體歸檔目錄的共同鎖。首次切換只能在重播結束後改名，日常追加不受影響。
    if not manifest.get('continuous'):
        yield
        return
    fd = os.open(root,os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd,fcntl.LOCK_SH)
        current = json.loads((root/'manifest.json').read_bytes())
        if current['run_id'] != manifest['run_id'] or not os.path.samestat(os.fstat(fd),root.stat()):
            raise ValueError('archive identity changed during replay planning')
        yield
    finally:
        os.close(fd)


def replay_sources(mapper_class, runs, writer, options, report, issues, workers=None):
    # 同一組重播共享成交索引，完成後釋放磁碟和檔案控制代碼，再開始下一個來源。
    index = writer.root / '.dedup.sqlite'
    try:
        with closing(sqlite3.connect(index)) as db:
            db.execute('PRAGMA temp_store=FILE')
            mapper = mapper_class(db)
            if mapper.family == 'binance' and 'run_merge' in report:
                mapper.trades = type(mapper.trades)(writer.journal.db)
            try:
                for root, manifest in runs:
                    with pinned_archive(root,manifest):
                        replay_run(root, manifest, mapper, writer, options, report, workers)
            finally:
                issues.update(mapper.issues)
                writer.close()
    finally:
        index.unlink(missing_ok=True)


def replay_pair(mapper_class, writer, options, report, issues, workers=None):
    # 各 run 只讀一次 raw，使用獨立簿、ticker 和成交索引，再合併兩邊的正規化列。
    previous, current = writer.journal.runs()
    replay_sources(mapper_class, [previous], writer, options, report, issues, workers)
    merge = report['run_merge']
    merge.update(previous_rows=writer.total, previous_raw_records=report['raw_records'])
    with TemporaryDirectory(dir=writer.root) as staging:
        incoming = Output(Path(staging), mapper_class.types, writer.journal, incoming=True)
        replay_sources(mapper_class, [current], incoming, options, report, issues, workers)
        merge.update(current_rows=incoming.total, current_raw_records=report['raw_records'] - merge['previous_raw_records'])
        merge_outputs(writer, incoming, merge)
        if writer.total != merge['previous_rows'] + incoming.total - merge['matched_rows']:
            raise ValueError('merged CSV row count does not match both replayed inputs')
        merge['output_rows'] = writer.total
        LOG.info('event=normalization_runs_merged matched_rows=%s output_rows=%s', merge['matched_rows'], writer.total)


def publish_revisions(mapper, journal, output, options, frozen):
    # 重新固定同一組來源上限並重算完整事件日；新版本驗收成功後才在本次輸出可見。
    revisions = {}
    for day in sorted(journal.revision_days):
        versions = output / 'revisions'
        versions.mkdir(exist_ok=True)
        with TemporaryDirectory(dir=versions) as stage:
            dest = Path(stage) / 'result'
            start,day_end = time_window(None,None,day)
            end = min(day_end,options[2])
            replay(mapper,None,dest,recover=options[0],start=start,end=end,batch_size=options[3],
                   result='compact',binance_workers=options[4],_frozen=frozen,_revision=True)
            dest.rename(versions / day)
        revisions[day] = f'revisions/{day}'
    return revisions


def process_runs(mapper_class, writer, options, report, path, frozen):
    # 即使正常化失敗也發布已處理範圍，所有可恢復的缺失都進入品質報告。
    # 依計畫順序重播各個 run，將成功、缺失或致命錯誤記在同一份報告。
    journal = writer.journal
    issues = Counter()
    try:
        count = report.get('binance_workers', 1)
        with ExitStack() as stack:
            workers = None
            if count > 1:
                workspace = stack.enter_context(TemporaryDirectory(dir=writer.root))
                workers = BinanceWorkers(count, workspace)
            if 'run_merge' in report:
                replay_pair(mapper_class, writer, options, report, issues, workers)
            else:
                replay_sources(mapper_class, journal.runs(), writer, options, report, issues, workers)
        if frozen is not None and journal.revision_days:
            report['revisions'] = publish_revisions(mapper_class, journal, writer.root, (*options, count), frozen)
        report['status'] = 'completed_with_warnings' if journal.warning_count else 'complete'
    except BaseException as exc:
        report.update(status='failed', error=f'{type(exc).__name__}: {exc}')
        raise
    finally:
        report.update(mapper_issues=dict(issues), warning_count=journal.warning_count)
        mapping_issues = set(issues).difference(('duplicate_trades', 'off_book_trades', 'duplicate_coinbase_ticker_variants','native_depth_reordered','replayed_buffered_depth'))
        review = journal.warning_count or journal.source_issues or mapping_issues or report['source_limitations'] or report['status'] == 'failed'
        report['data_quality'] = 'review_required' if review else 'no_detected_issue'
        journal.publish(path, report)
        LOG.info('event=normalization_finished exchange=%s status=%s rows=%s', mapper_class.family, report['status'], writer.total)


def mapper_for(family):
    # 由交易所名稱載入對應的離線 mapper。
    # 回傳 Mapper 類別，等重播建立工作資料庫後才以該連線初始化。
    return import_module(f'.mappers.{family}', __package__).Mapper


def cli():
    # 保留既有入口，單家及多家共用參數與狀態規則。
    # 將命令列參數交給 replay_cli，由它決定單程序或分市場並行處理。
    from .replay_cli import main
    main()
