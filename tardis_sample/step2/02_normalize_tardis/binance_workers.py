"""Binance 按市場與商品分工。主程序驗證全域序號，子程序依序映射並獨佔各自的 CSV。"""
from collections import Counter, deque
from concurrent.futures import ProcessPoolExecutor
from contextlib import closing, ExitStack
from multiprocessing import get_context
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory

from common import LOG
from common.channel_archive import read_catalog, replay_catalog
from .books.binance import BinanceBooks
from .replay_input import RunReader
from .replay_report import ReplayJournal


class OrderedReplayRequired(Exception):
    """一筆映射錯誤要求重置其他商品時，從同一份凍結計畫依全域順序重播。"""


def global_reset():
    # 子程序只擁有部分商品，跨商品的映射異常需要全域同步。
    raise OrderedReplayRequired('mapper requested a global reset')


class Partition:
    def __init__(self, state, stats, root, run_id, dest, incoming, start, end, batch_size, targets):
        # 每席有自己的成交索引，跨 run 保留同一商品的 ID 與交接來源。
        from .mappers.binance import Mapper
        from .csv_output import Output
        self.db = sqlite3.connect(state)
        self.db.execute('PRAGMA temp_store=FILE')
        self.metrics = sqlite3.connect(stats)
        self.journal = ReplayJournal(self.metrics)
        self.journal.current = str(root)
        self.journal.targets = targets
        self.writer = Output(dest, Mapper.types, self.journal)
        self.reader = RunReader(root, {}, self.db, self, global_reset, False, 0)
        self.mapper = Mapper(self.db)
        self.engine = BinanceBooks(self.mapper, self.reader)
        self.reader.invalidate_source = self.invalidate
        self.mapper.on_invalid = self.reader.invalid_payload
        self.mapper.trades.bind(root, run_id, incoming, self.append)
        self.start, self.end = start, end
        self.batch_size, self.uncommitted = batch_size, 0
        self.warnings = []
        self.seq = 0

    def append(self, warning):
        # 記下觸發操作的提交序號，讓主程序依原順序刊登不同席位的警告。
        self.warnings.append((self.seq, warning))

    def invalidate(self, market, symbol, channel):
        # 映射時無法歸屬單一商品的錯誤，交由全域順序重播決定重置範圍。
        if not symbol:
            global_reset()
        self.engine.invalidate(market, symbol, channel)

    def result(self, previous):
        # 每批只回傳列數與警告，CSV 和大量狀態都留在擁有該商品的席位。
        warnings, self.warnings = self.warnings, []
        return self.writer.total - previous, warnings


def start_partition(*args):
    # spawn 後才開啟資料庫與檔案，每個程序只服務一個分區。
    global partition
    partition = Partition(*args)


def process_batch(batch):
    # 同一商品的行情、重連、快照和增量照提交順序走原來的 mapper。
    from .mapping import consume_record
    previous = partition.writer.total
    for position, record in batch:
        partition.reader.at = position
        partition.seq = position[2]
        consume_record(record, partition.engine, partition.writer, partition.reader, partition.start, partition.end)
    partition.uncommitted += len(batch)
    if partition.uncommitted >= partition.batch_size:
        partition.db.commit()
        partition.uncommitted = 0
    return partition.result(previous)


def control_partition(scope):
    # 輸入端的缺段或失效控制會排在之前已提交的批次之後。
    if scope:
        partition.engine.invalidate(*scope)
    else:
        partition.engine.reset()
    return partition.result(partition.writer.total)


def finish_partition():
    # 正常結束才交付已關閉的報表索引，下個 run 可繼續使用成交去重表。
    partition.writer.close()
    partition.journal.flush_sources()
    partition.metrics.commit()
    partition.metrics.close()
    partition.db.commit()
    partition.db.close()
    return partition.mapper.issues, partition.writer.total


class Dispatch:
    def __init__(self, count, open_pool, owners, writer, batch_size):
        # 限制待處理批次的數量與原文字節，避免讀取速度超過 worker 時累積整天資料。
        self.open_pool, self.owners, self.writer = open_pool, owners, writer
        self.pools = {}
        self.limit = min(batch_size, 4096)
        self.loads = [0] * count
        self.groups, self.pending = {}, deque()
        self.size, self.bytes = 0, 0

    def assign(self, counts, loads):
        # 既有商品保持原席位，新增商品由大到小放到估計負荷最低的程序。
        for pair, count in counts.items():
            if pair in self.owners:
                loads[self.owners[pair]] += count
        for pair, count in counts.most_common():
            if pair not in self.owners:
                self.owners[pair] = min(range(len(loads)), key=loads.__getitem__)
                loads[self.owners[pair]] += count

    def use_receipts(self, reader):
        # 每日封存的來源收據已有商品筆數，舊格式或缺收據時改用第一個讀到的批次估計。
        if reader.manifest.get('archive_identity') not in ('verified_hot', 'verified_cold'):
            return
        run_id = reader.manifest.get('run_id')
        bound = reader.manifest.get('sealed_through_seq', reader.manifest.get('raw_records'))
        try:
            catalog = replay_catalog(reader.root, run_id)
            if catalog is None:
                return
            with read_catalog(catalog, run_id) as db:
                rows = db.execute('SELECT market,symbol,sum(rows) FROM member_feeds WHERE last<=? GROUP BY market,symbol',
                                  (bound if bound is not None else 2**63-1,))
                counts = Counter({(market, symbol): n for market, symbol, n in rows})
        except (ValueError, OSError, sqlite3.Error):
            return
        self.assign(counts, [0] * len(self.loads))

    def add(self, position, record):
        # 接收端只讀一次原文，每個商品只有一位 CSV 與訂單簿擁有者。
        pair = record['exchange'], record['symbol']
        self.groups.setdefault(pair, []).append((position, record))
        self.size += 1
        raw = record.get('raw')
        if isinstance(raw, (str, bytes)):
            self.bytes += len(raw)
        if self.size >= self.limit or self.bytes >= 4 * 1024 * 1024:
            self.submit()

    def submit(self):
        # 先按本批實際流量放置最重的新商品，後續批次與交接 run 固定沿用擁有者。
        if not self.groups:
            return
        counts = Counter({pair: len(group) for pair, group in self.groups.items()})
        self.assign(counts, self.loads)
        batches = {}
        for pair, group in self.groups.items():
            batches.setdefault(self.owners[pair], []).extend(group)
        self.groups, self.size, self.bytes = {}, 0, 0
        futures = []
        for slot, group in batches.items():
            if slot not in self.pools:
                self.pools[slot] = self.open_pool(slot)
            futures.append(self.pools[slot].submit(process_batch, group))
        self.pending.append(futures)
        if len(self.pending) >= 3:
            self.collect()

    def collect(self):
        # 逐批收割並恢復跨商品警告順序，子程序失敗直接向整家重播回報。
        warnings = []
        for future in self.pending.popleft():
            try:
                count, batch_warnings = future.result()
            except OSError as exc:
                raise RuntimeError('Binance worker I/O failed') from exc
            self.writer.total += count
            warnings.extend(batch_warnings)
        for _, warning in sorted(warnings, key=lambda item: item[0]):
            self.writer.journal.append(warning)

    def drain(self):
        # 遇到輸入異常、進度或收尾時，先交付該位置之前的行情與警告。
        self.submit()
        while self.pending:
            self.collect()

    def append(self, warning):
        # 輸入目錄、原文與正式序號的問題只由全域 reader 報一次。
        self.drain()
        self.writer.journal.append(warning)

    def control(self, *scope):
        # 完成缺口以前的交易，再把全域或有限來源的失效傳給每個分區。
        self.drain()
        self.pending.append([pool.submit(control_partition, scope) for pool in self.pools.values()])
        self.collect()

    def consume(self, reader, report):
        # 讀取端沿用完整收據與序號檢查，保留每十萬筆準確的進度。
        reader.warnings, reader.reset, reader.invalidate_source = self, self.control, self.control
        count = 0
        with closing(reader.records()) as records:
            for record in records:
                self.add(reader.at, record)
                count += 1
                report['raw_records'] += 1
                if count % 100000 == 0:
                    self.drain()
                    LOG.info('event=normalization_progress run=%s raw_records=%s csv_rows=%s', reader.root, count, self.writer.total)
        self.control()
        return count


class BinanceWorkers:
    def __init__(self, count, work):
        # 商品分配與私有成交索引在同一次重播的所有 run 之間保留。
        self.count, self.work, self.owners = count, Path(work), {}

    def consume(self, reader, mapper, writer, start, end, batch_size, report):
        # 獨立的執行器保證商品在每個 run 內固定由同一程序持有。
        with TemporaryDirectory(dir=self.work) as run_dir, ExitStack() as stack:
            def open_pool(slot):
                # 只有確實收到行情的分區才建立程序與資料庫。
                args = (self.work / f'{slot}.sqlite', Path(run_dir) / f'{slot}.sqlite', reader.root,
                        reader.manifest.get('run_id'), writer.root, writer.incoming, start, end, batch_size, writer.journal.targets)
                return stack.enter_context(ProcessPoolExecutor(max_workers=1, mp_context=get_context('spawn'),
                                                               initializer=start_partition, initargs=args))
            dispatch = Dispatch(self.count, open_pool, self.owners, writer, batch_size)
            dispatch.use_receipts(reader)
            count = dispatch.consume(reader, report)
            results = {slot: pool.submit(finish_partition) for slot, pool in dispatch.pools.items()}
            for slot, future in results.items():
                issues, rows = future.result()
                mapper.issues.update(issues)
                writer.journal.import_partition(Path(run_dir) / f'{slot}.sqlite', writer.incoming)
                LOG.info('event=normalization_worker_complete run=%s worker=%s raw_records=%s csv_rows=%s',
                         reader.root, slot+1, dispatch.loads[slot], rows)
        return count
