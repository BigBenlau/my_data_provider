"""尚未確認的原文緩衝、批次寫入與 ACK 回收。"""
import json
from pathlib import Path
import queue
import threading
import time
from common import LOG
from ..runtime.network.transport import key
from .raw import StorageError
from ..runtime.redundancy import stable_json

from . import pending_ranges

from .schema import disk_guard

class DurableSpool:
    """worker 的暫存佇列；背景批次落盤後才可送出，ACK 後刪除。"""
    def __init__(self, root, options, database):
        # 復用同 worker 的序號；容器重啟不覆蓋未交付內容。
        # 從 spool.sqlite 還原持久序號及 ACK，再啟動接收新資料的背景寫入緒。
        self.root = Path(root); self.root.mkdir(parents=True, exist_ok=True)
        self.options = options; self.lock = threading.RLock()
        self.space = threading.Condition(self.lock)
        self.commits = {}
        self.written_bytes = 0
        self.capacity_waits = 0; self.last_capacity_warning = None
        self.memory_lock = threading.Lock(); self.queued_bytes = 0
        self.db = database(self.root / 'spool.sqlite')
        self.db.executescript('CREATE TABLE IF NOT EXISTS items(seq INTEGER PRIMARY KEY,payload TEXT);'
                             'CREATE TABLE IF NOT EXISTS state(id INTEGER PRIMARY KEY,seq INTEGER,ack INTEGER);'
                             'INSERT OR IGNORE INTO state VALUES(1,0,0);')
        self.seq, self.ack = self.db.execute('SELECT seq,ack FROM state').fetchone()
        self.written = self.seq; self.error = None; self.high_water = 0
        pending_ranges.register(self.db)
        self.bytes = self.restore_usage()
        self.oldest_us = 0; self.last_checkpoint = time.monotonic(); self.refresh_oldest()
        self.queue = queue.Queue(100000); self.last_write = time.monotonic()
        self.thread = threading.Thread(target=self.loop, daemon=True, name='durable-spool')
        self.thread.start()

    def restore_usage(self):
        # 用同一交易保存的游標與位元組計數恢復；舊版或離線排空後游標不同才掃描 payload。
        # 回傳尚待確認的 payload 總大小，供容量限制和健康報告使用。
        with self.db:
            self.db.execute('CREATE TABLE IF NOT EXISTS spool_usage(id INTEGER PRIMARY KEY,written INTEGER,ack INTEGER,bytes INTEGER)')
            row = self.db.execute('SELECT bytes FROM spool_usage WHERE id=1 AND written=? AND ack=? AND bytes>=0',
                                  (self.written, self.ack)).fetchone()
            if row:
                return row[0]
            size = self.db.execute('SELECT coalesce(sum(length(cast(payload AS BLOB))),0) FROM items').fetchone()[0]
            self.save_usage(self.written, self.ack, size)
            return size

    def save_usage(self, written, ack, size):
        # 呼叫端在新增或清理 items 的同一筆交易內更新，故障後可一致地重啟。
        # 保存的是寫入游標、確認游標及兩者之間佇列的大小。
        self.db.execute('INSERT OR REPLACE INTO spool_usage VALUES(1,?,?,?)', (written, ack, size))

    def emit(self, record):
        # 不在收訊主循環執行 fsync；容量滿時立即回報致命儲存錯誤。
        # 將紀錄編碼並送入記憶體佇列，此時仍須等待背景交易落盤。
        if self.error: raise StorageError(str(self.error))
        with self.memory_lock:
            # 只有成功進入佇列才推進接收計數；被拒絕的資料不計入可交付範圍。
            sequence = self.seq + 1
            payload = stable_json(dict(record, delivery_sequence=sequence))
            size = len(payload.encode())
            limit = self.options.get('memory_queue_bytes', 64 * 1024**2)
            if self.queued_bytes + size > limit:
                raise StorageError(f'spool memory byte limit exceeded: queued_bytes={self.queued_bytes} record_bytes={size} limit_bytes={limit}')
            session = record.get('session') if record['kind']=='ws' else None
            try: self.queue.put_nowait((sequence, payload, key(record), record['local_timestamp'], session))
            except queue.Full as exc: raise StorageError('spool memory queue full') from exc
            self.seq = sequence
            self.queued_bytes += size
        self.high_water = max(self.high_water, self.queue.qsize())
        return self.seq

    def write(self, batch):
        # 序號與 payload 在同一交易提交，禁止傳送尚未持久化的資料。
        # 整批成功後才推進可傳送序號，使重啟可從最後持久游標恢復。
        size = sum(len(r[1].encode()) for r in batch)
        with self.space:
            self.wait_for_space(size)
            disk_guard(self.root, self.options['min_free_gib'])
            with self.db:
                self.db.executemany('INSERT INTO items VALUES(?,?)', (row[:2] for row in batch))
                pending_ranges.record_ranges(self.db,[(r[0],r[2],r[3]) for r in batch])
                self.db.execute('UPDATE state SET seq=? WHERE id=1', (batch[-1][0],))
                self.save_usage(batch[-1][0], self.ack, self.bytes + size)
            # 每路最多兩個會話，候選與現役各用自己的提交收據；只在交易成功後替換。
            committed = time.time_ns()//1000
            newest = {}
            for row in batch:
                if len(row)>4 and row[4]:
                    newest[row[2],row[4]] = (row[0],row[3],committed)
            for (name,session),receipt in newest.items():
                lanes = self.commits.setdefault(name,{})
                lanes[session] = receipt
                if len(lanes)>2:
                    del lanes[min(lanes,key=lanes.get)]
            self.written = batch[-1][0]; self.bytes += size; self.written_bytes += size
            if not self.oldest_us: self.refresh_oldest()
            self.last_write = time.monotonic()
        with self.memory_lock: self.queued_bytes -= size

    def wait_for_space(self, size):
        # 只有邏輯額度短缺可短暫等待；等待時釋放 SQLite 鎖，讓交付執行緒接收 ACK。
        limit = self.options['spool_max_bytes']
        if self.bytes + size <= limit:
            return
        timeout = self.options.get('spool_capacity_wait_seconds', 10)
        # 單批超過容量上限就直接報錯；可容納的批次才檢查剩餘磁碟並等待 ACK。
        if size <= limit and timeout > 0:
            disk_guard(self.root, self.options['min_free_gib'])
            self.capacity_waits += 1
            now = time.monotonic()
            if self.last_capacity_warning is None or now - self.last_capacity_warning >= 10:
                LOG.warning('event=spool_waiting_for_ack root=%s pending_bytes=%s batch_bytes=%s wait_s=%s',
                            self.root, self.bytes, size, timeout)
                self.last_capacity_warning = now
            if self.space.wait_for(lambda: self.bytes + size <= limit, timeout):
                return
        raise StorageError(f'unacknowledged spool exceeds capacity: pending_bytes={self.bytes} batch_bytes={size} limit_bytes={limit}')

    def loop(self):
        # 將短時間內收到的訊息合成一筆磁碟交易；任何錯誤都通知主程序。
        # 批次達上限、期限到達或收到停止訊號，都會觸發最後一次寫入。
        batch = []; deadline = time.monotonic() + self.options['flush_seconds']
        try:
            while True:
                try: item = self.queue.get(timeout=max(.001, deadline - time.monotonic()))
                except queue.Empty: item = 'flush'
                if item is None:
                    if batch: self.write(batch)
                    return
                if item != 'flush': batch.append(item)
                if len(batch) >= self.options['batch_size'] or time.monotonic() >= deadline:
                    if batch: self.write(batch); batch = []
                    deadline = time.monotonic() + self.options['flush_seconds']
        except BaseException as exc:
            self.error = exc
            LOG.exception('event=spool_failed root=%s', self.root)

    def acknowledge(self, sequence):
        # ACK 只能前進到已落盤位置；清理 payload 但保留持久序號。
        with self.lock:
            if sequence < self.ack or sequence > self.written:
                raise ValueError('invalid sealed sequence acknowledgement')
            # 只計算本次確認的前綴，避免積壓越大、每次確認越慢。
            released = self.bytes
            if sequence < self.written:
                released = self.db.execute('SELECT coalesce(sum(length(cast(payload AS BLOB))),0) '
                                           'FROM items WHERE seq<=?', (sequence,)).fetchone()[0]
            # 同一交易更新游標和容量，再喚醒正在等候空間的寫入緒。
            with self.db:
                self.db.execute('DELETE FROM items WHERE seq<=?', (sequence,))
                self.db.execute('DELETE FROM pending_ranges WHERE block<=? AND last<=?',(sequence//1024,sequence))
                self.db.execute('UPDATE state SET ack=? WHERE id=1', (sequence,))
                self.save_usage(self.written, sequence, self.bytes - released)
            self.ack = sequence
            self.bytes -= released; self.refresh_oldest()
            self.space.notify_all()
            if not self.bytes and time.monotonic() - self.last_checkpoint >= 60:
                self.db.execute('PRAGMA wal_checkpoint(TRUNCATE)'); self.last_checkpoint = time.monotonic()

    def refresh_oldest(self):
        # 快取佇列首筆的接收時間；健康回報不另外查詢或等待資料庫鎖。
        # 沒有待送紀錄時清空最舊時間，避免健康報告沿用上一批的延遲。
        row = self.db.execute('SELECT payload FROM items ORDER BY seq LIMIT 1').fetchone()
        self.oldest_us = json.loads(row[0]).get('local_timestamp', 0) if row else 0

    def close(self):
        # 排空背景寫入，保留尚未 ACK 的磁碟資料供下次接續。
        # 此處等待寫入緒結束，資料庫連線還要供 sender 查詢待交付批次。
        while self.thread.is_alive() and not self.error:
            try: self.queue.put(None, timeout=.1); break
            except queue.Full: pass
        self.thread.join(timeout=60)
        if self.thread.is_alive(): raise StorageError('spool drain timeout')
        if self.error: raise StorageError(str(self.error))

    def close_database(self):
        # sender 取消後背景查詢可能仍在執行；取得同一把鎖才關閉 SQLite。
        # 關閉後不再從該連線讀取待送封包或更新確認位置。
        with self.lock:
            self.db.close()
