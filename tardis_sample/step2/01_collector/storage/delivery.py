"""待交付緩衝與 A/B 合併提交日誌；確認必須晚於正式 JSONL 持久化。"""
from collections import defaultdict
from itertools import groupby
import json
import logging
import os
from pathlib import Path
import queue
import shutil
import sqlite3
import threading
import time
from common import LOG, utc
from common.segments import first_seq
from ..runtime.network.transport import key
from .raw import StorageError
from .window import WINDOW_US
from ..runtime.redundancy import stable_json, source_inventory
from ..runtime.replicas.replica_protocol import Decoder
from .archive.retention import IndexArchive, sync_directory

def database(path):
    # WAL 只使用主機本地磁碟，完整同步保護程序崩潰後的游標。
    # 建立父目錄及連線，設定同步方式和鎖等待時間後交給呼叫端管理。
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=30, check_same_thread=False)
    db.execute('PRAGMA journal_mode=WAL')
    db.execute('PRAGMA synchronous=FULL')
    db.execute('PRAGMA busy_timeout=30000')
    # 維持每次提交完整同步，延後主檔 checkpoint 以合併重複索引頁寫入。
    db.execute('PRAGMA wal_autocheckpoint=16384')
    # spool 的讀取、刪除與背景追加也需要頁面快取，避免小快取來回換頁。
    db.execute('PRAGMA cache_size=-65536')
    return db


def disk_guard(path, reserve):
    # 寫入前檢查保留空間；不足時停止而不是刪除未確認資料。
    # 以實際可用位元組和保留 GiB 比較，讓呼叫端在開始交易前收到 StorageError。
    free = shutil.disk_usage(path).free
    if free < reserve * 1024**3:
        raise StorageError(f'free disk below configured reserve: free_bytes={free} reserve_gib={reserve}')


class Spool:
    """worker 的暫存佇列；背景批次落盤後才可送出，ACK 後刪除。"""
    def __init__(self, root, options):
        # 復用同 worker 的序號；容器重啟不覆蓋未交付內容。
        # 從 spool.sqlite 還原持久序號及 ACK，再啟動接收新資料的背景寫入緒。
        self.root = Path(root); self.root.mkdir(parents=True, exist_ok=True)
        self.options = options; self.lock = threading.RLock()
        self.space = threading.Condition(self.lock)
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
            try: self.queue.put_nowait((sequence, payload, key(record), record['local_timestamp']))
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


SCHEMA = '''
CREATE TABLE IF NOT EXISTS inputs(worker TEXT PRIMARY KEY,cursor INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS seen(seq INTEGER PRIMARY KEY,feed INTEGER,ident BLOB,digest BLOB,strong INTEGER,received INTEGER);
CREATE TABLE IF NOT EXISTS feed_names(id INTEGER PRIMARY KEY,name TEXT NOT NULL UNIQUE);
CREATE INDEX IF NOT EXISTS event_lookup ON seen(feed,ident,digest);
CREATE TABLE IF NOT EXISTS outbox(seq INTEGER PRIMARY KEY,payload TEXT);
CREATE TABLE IF NOT EXISTS output(id INTEGER PRIMARY KEY,seq INTEGER,written INTEGER,path TEXT,offset INTEGER,opened REAL);
INSERT OR IGNORE INTO output VALUES(1,0,0,NULL,0,0);
CREATE TABLE IF NOT EXISTS notices(id INTEGER PRIMARY KEY AUTOINCREMENT,level TEXT,body TEXT);
CREATE TABLE IF NOT EXISTS variant_notice_counts(minute INTEGER,market TEXT,channel TEXT,category TEXT,total INTEGER,
 PRIMARY KEY(minute,market,channel,category)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS markers(worker TEXT,feed TEXT,session TEXT,u INTEGER,PRIMARY KEY(worker,feed,session));
CREATE TABLE IF NOT EXISTS gaps(worker TEXT,feed TEXT,start_u INTEGER,end_u INTEGER,created REAL,resolved INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS edges(seq INTEGER PRIMARY KEY,feed TEXT,u INTEGER,previous INTEGER,first INTEGER,reset INTEGER);
CREATE INDEX IF NOT EXISTS edge_lookup ON edges(feed,u);
CREATE INDEX IF NOT EXISTS futures_depth_children ON edges(feed,previous,u)
 WHERE reset=0 AND previous<u AND feed GLOB 'binance-futures/*/depth@0ms';
CREATE TABLE IF NOT EXISTS fork_watch(gap INTEGER PRIMARY KEY,endpoint_seq INTEGER,checked_seq INTEGER,need_parent INTEGER);
CREATE TABLE IF NOT EXISTS fork_protection(feed TEXT PRIMARY KEY,gap INTEGER,requested REAL);
CREATE TABLE IF NOT EXISTS fork_proofs(gap INTEGER PRIMARY KEY,before_u INTEGER,after_u INTEGER);
CREATE TABLE IF NOT EXISTS conflicts(feed TEXT,created REAL,seq INTEGER,variant_seq INTEGER,category TEXT);
CREATE INDEX IF NOT EXISTS conflict_feed_time ON conflicts(feed,created);
CREATE TABLE IF NOT EXISTS session_faults(worker TEXT,feed TEXT,session TEXT,reason TEXT,created REAL,
 PRIMARY KEY(worker,feed)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS totals(name TEXT PRIMARY KEY,value INTEGER);
CREATE TABLE IF NOT EXISTS snapshot_requests(gap INTEGER PRIMARY KEY);
CREATE TABLE IF NOT EXISTS variants(seq INTEGER PRIMARY KEY,digest TEXT,category TEXT);
CREATE TABLE IF NOT EXISTS segments(name TEXT PRIMARY KEY,first_seq INTEGER,last_seq INTEGER,compressed INTEGER DEFAULT 0);
CREATE INDEX IF NOT EXISTS segment_cursor ON segments(last_seq);
CREATE TABLE IF NOT EXISTS coverage_changes(worker,feed,received,details,PRIMARY KEY(worker,feed,received));
CREATE TABLE IF NOT EXISTS transport_log(id INTEGER PRIMARY KEY,worker TEXT,feed TEXT,event TEXT,details TEXT,received INTEGER);
CREATE TABLE IF NOT EXISTS sealed_at(name TEXT PRIMARY KEY,closed REAL NOT NULL);
CREATE TRIGGER IF NOT EXISTS segment_clock AFTER INSERT ON segments BEGIN
 INSERT INTO sealed_at(name,closed) VALUES(new.name,strftime('%s','now')); END;
'''


from ..runtime.replicas.evidence import Evidence
from . import pending_ranges


class MergeStore:
    """唯一合併資料庫；JSONL 提交後才確認輸入，不永久保存副本原文。"""
    def __init__(self, root, config, *, background_notices=False, continuous=False):
        # 先恢復未完成提交，再允許 worker 取得 ACK。
        self.root = Path(root); self.options = config['redundancy']; self.config = config
        self.background_notices = background_notices
        self.continuous = continuous
        self.importing = False
        self.folders = {}
        self.last_notice_minute = None
        (self.root / 'raw').mkdir(parents=True, exist_ok=True)
        self.db = database(self.root / '_state' / 'merge.sqlite')
        # 隨機事件索引需要足夠快取；避免容器 bind mount 頻繁讀取索引頁。
        self.db.execute('PRAGMA cache_size=-65536')
        self.db.executescript(SCHEMA); self.counters = {}
        self.evidence = Evidence(self.db)
        self.decoder = Decoder()
        self.duplicate_floor = None
        self.prepare_keys()
        self.recover_output(); self.flush()
        from .window import WindowIndex
        self.archive = WindowIndex(self.db) if continuous else IndexArchive(self.db, self.root, self.evidence)

    def prepare_keys(self):
        # 新 run 使用緊湊鍵；開啟既有文字表時保留原編碼與歷史索引。
        # 以 seen.feed 的欄位型別判斷字典版本，使舊批次仍能查到先前的事件。
        types = {row[1]: row[2] for row in self.db.execute('PRAGMA table_info(seen)')}
        self.compact = types['feed'].upper() == 'INTEGER'
        self.feed_ids = {}
        if self.compact:
            with self.db:
                self.db.executemany('INSERT OR IGNORE INTO feed_names(name) VALUES(?)',
                                    [(name,) for name in sorted(source_inventory(self.config))])
            self.feed_ids = dict(self.db.execute('SELECT name,id FROM feed_names'))

    def feed_key(self, feed):
        # 常見來源從已提交的字典讀取；額外來源與事件同交易，回滾不會留下快取。
        # 回傳值可直接用於 seen 查詢，型別隨批次的索引格式而定。
        if not self.compact:
            return feed
        if feed in self.feed_ids:
            return self.feed_ids[feed]
        self.db.execute('INSERT OR IGNORE INTO feed_names(name) VALUES(?)', (feed,))
        return self.db.execute('SELECT id FROM feed_names WHERE name=?', (feed,)).fetchone()[0]

    def packed_key(self, value):
        # 只轉換可逐字還原的小寫十六進位；其他 REST 身分保留原字串及大小寫。
        # 轉換前先檢查編碼能否完整往返，避免兩個不同原生鍵被當成同一個。
        if self.compact and isinstance(value, str) and len(value) in (32, 64):
            try:
                packed = bytes.fromhex(value)
            except ValueError:
                return value
            if packed.hex() == value:
                return packed
        return value

    def observed_feeds(self):
        # 歷史與熱索引共用永久來源字典；僅回報真的有行情的來源。
        # 將近期與歷史索引的來源聯集轉回可顯示的 channel 名稱。
        query = ('SELECT DISTINCT feed FROM source_counts' if self.continuous else
                 'SELECT DISTINCT feed FROM seen UNION SELECT DISTINCT feed FROM archive.seen')
        if self.compact:
            query = f'SELECT name FROM feed_names WHERE id IN ({query})'
        return {row[0] for row in self.db.execute(query)}

    def recover_output(self):
        # 封存改名與游標提交之間崩潰時補登目錄；已確認原檔消失必須報錯。
        # 比對磁碟長度與已提交偏移，決定可接續開放段或補登已改名的封段。
        path, offset, written = self.db.execute('SELECT path,offset,written FROM output').fetchone()
        if not path: return
        current = self.root / path; sealed = current.with_suffix('')
        if current.exists():
            if current.stat().st_size < offset: raise StorageError('committed JSONL truncated')
            return
        if not sealed.exists():
            if offset: raise StorageError('committed JSONL missing')
            return
        if sealed.stat().st_size != offset: raise StorageError('sealed JSONL size mismatch')
        sync_directory(sealed.parent)
        with self.db:
            self.db.execute('INSERT OR IGNORE INTO segments(name,first_seq,last_seq) VALUES(?,?,?)',
                            (sealed.relative_to(self.root / 'raw').as_posix(), first_seq(sealed), written))
            self.db.execute('UPDATE output SET path=NULL,offset=0 WHERE id=1')

    def notice(self, event, **fields):
        # 狀態與缺口先進交易日誌；不把副本 payload 放到運行日誌。
        level = 'INFO' if event in ('connect_attempt', 'first_message', 'ws_refreshed', 'variant_summary') else 'WARNING'
        self.db.execute('INSERT INTO notices(level,body) VALUES(?,?)',
                        (level, stable_json(dict(event=event, **fields))))

    def queue_variant_summaries(self, before=None):
        # 結束的分鐘移入既有通知佇列；正常收尾時也交付最後不足一分鐘的計數。
        with self.db:
            rows = self.db.execute('DELETE FROM variant_notice_counts WHERE ? IS NULL OR minute < ? '
                                   'RETURNING minute,market,channel,category,total', (before, before)).fetchall()
            for minute, market, channel, category, total in rows:
                self.notice('variant_summary', minute_utc=utc(minute * 60_000_000, '%Y-%m-%dT%H:%MZ'),
                            market=market, channel=channel, category=category, count=total)

    def pending_notices(self):
        # 固定批次讀取已落盤的通知，避免異常風暴一次佔滿記憶體。
        minute = int(time.time() // 60)
        if minute != self.last_notice_minute:
            self.queue_variant_summaries(minute)
            self.last_notice_minute = minute
        return self.db.execute('SELECT id,level,body FROM notices ORDER BY id LIMIT 256').fetchall()

    @staticmethod
    def print_notices(rows):
        # 終端與檔案寫入可能很慢，在磁碟提交後完成。
        # 逐筆使用保存的日誌等級輸出，讓寫入路徑與顯示速度分開。
        for ident, level, body in rows:
            LOG.log(getattr(logging, level), 'event=replica_notice details=%s', body)

    def confirm_notices(self, last_id):
        # 僅在日誌輸出後刪除本批，崩潰重播可能重印但不會跨過待寫通知。
        # last_id 代表這次成功印出的最後一筆，之後新增的通知保留。
        with self.db: self.db.execute('DELETE FROM notices WHERE id<=?', (last_id,))

    def drain_notices(self):
        # 離線重播與正常結束時，印完尚未交給日誌的所有批次。
        # 反覆取出最早一組通知並確認其末筆，直到待印清單為空。
        while rows := self.pending_notices():
            self.print_notices(rows)
            self.confirm_notices(rows[-1][0])

    def ingest_ordered(self, batch):
        # 固定席位的已封段資料依接收順序交錯，一批僅一次提交及同步原文。
        disk_guard(self.root, self.options['min_free_gib'])
        cursors = {worker: self.cursor(worker) for worker in {item[0] for item in batch}}
        self.duplicate_floor = {}
        self.counters.clear()
        if self.continuous:
            self.archive.counts = {}
        try:
            with self.db:
                # 固定這一批的讀寫交易，一併提交原生身分、輸入游標及輸出。
                self.db.execute('BEGIN IMMEDIATE')
                self.sequence = self.db.execute('SELECT seq FROM output').fetchone()[0]
                for worker, record in batch:
                    seq = record['delivery_sequence']
                    if seq <= cursors[worker]:
                        continue
                    if seq != cursors[worker] + 1:
                        raise ValueError(f'non-contiguous input: {worker}/{seq}')
                    self.input_seq = seq
                    self.consume(worker, record)
                    cursors[worker] = seq
                if self.continuous:
                    self.archive.commit_counts()
                self.db.executemany('INSERT INTO totals VALUES(?,?) ON CONFLICT(name) DO UPDATE SET '
                                    'value=value+excluded.value',self.counters.items())
                for worker, cursor in cursors.items():
                    self.db.execute('INSERT OR REPLACE INTO inputs VALUES(?,?)', (worker,cursor))
                    if worker in self.duplicate_floor:
                        self.db.execute('UPDATE capture_segments SET start_output=min(start_output,?) '
                                        'WHERE worker=? AND required_output IS NULL',(self.duplicate_floor[worker]-1,worker))
                self.db.execute('UPDATE output SET seq=? WHERE id=1', (self.sequence,))
            self.flush()
            if not self.background_notices:
                self.drain_notices()
        except (OSError, sqlite3.Error) as exc:
            self.evidence.cache.clear()
            raise StorageError(str(exc)) from exc
        except Exception:
            self.evidence.cache.clear()
            raise
        finally:
            self.duplicate_floor = None

    def consume(self, worker, record):
        # 連線事件只進狀態日誌；正式輸出只包含原生行情及 REST 回應。
        # 對行情交由 adapter 拆出可識別事件，再由合併器決定哪些記錄要提交。
        if record.get('kind') == 'event':
            if record.get('event')=='coverage_changed':
                self.db.execute('INSERT OR IGNORE INTO coverage_changes VALUES(?,?,?,?)',
                                (worker,key(record),record['local_timestamp'],stable_json(record['details'])))
                return
            if record.get('event') in ('disconnected','connect_attempt','ws_rate_limited'):
                self.db.execute('INSERT INTO transport_log(worker,feed,event,details,received) VALUES(?,?,?,?,?)',
                                (worker,key(record),record['event'],stable_json(record.get('details',{})),record['local_timestamp']))
            self.notice(record.get('event', 'worker_event'), worker=worker,
                        feed=key(record), details=record.get('details', {}))
            return
        try: events = self.decoder.events(record)
        except (ValueError, KeyError, TypeError) as exc:
            self.session_fault(worker,record,'invalid_payload')
            self.notice('invalid_payload', worker=worker, feed=key(record), reason=str(exc))
            self.stage(dict(record, identity_unverified=True, validation_error=str(exc)))
            return
        for event in events:
            self.observe_marker(worker, event)
            self.merge(worker, event)

    def identities(self, strong, feed_id, ident, fingerprint, received):
        # 同一次索引查詢辨識相同原文與變體；無歷史索引時省去空資料庫查詢。
        if not strong: return None, None
        conflict = None
        tables = ('seen', 'archive.seen') if self.archive.has_seen else ('seen',)
        # 以來源、原生身分及摘要查詢，讓呼叫端區分已知內容和同 ID 的其他版本。
        for table in tables:
            query = f'SELECT seq,digest FROM {table} WHERE feed=? AND ident=?'
            rows = (self.db.execute(query+' AND received BETWEEN ? AND ?',(feed_id,ident,received-WINDOW_US,received+WINDOW_US))
                    if self.continuous else self.db.execute(query,(feed_id,ident)))
            for sequence, digest in rows:
                if digest == fingerprint: return sequence, None
                if conflict is None: conflict = []
                conflict.append(sequence)
        return None, conflict

    def merge(self, worker, event):
        # 衝突版本保留；只有內容相同的已知副本才省略輸出。
        record = event['record']; feed = key(record)
        feed_id = self.feed_key(feed)
        ident, digest = self.packed_key(event['ident']), self.packed_key(event['digest'])
        # 先查同一事件的已知版本，再為需要保留的記錄分配正式序號。
        existing, conflict = self.identities(event['strong'], feed_id, ident, digest, record['local_timestamp'])
        if not event['strong']: record = dict(record, identity_unverified=True)
        duplicate = existing is not None
        if duplicate and self.duplicate_floor is not None:
            self.duplicate_floor[worker] = min(existing,self.duplicate_floor.get(worker,existing))
        if existing is None:
            if not event['strong']:
                self.counters['identity_unverified'] = self.counters.get('identity_unverified',0)+1
            # 合併來源跨 worker session 持續觀察，兩路同時重連也不能隱藏缺口。
            if event['marker']:
                merged = dict(event, record=dict(record, session='merged'))
                self.observe_marker('__merged__', merged)
            if conflict:
                category = self.classify_conflict(worker,feed,conflict,event)
                record = dict(record, conflict_category=category)
            if self.importing and worker!='legacy' and event['strong']:
                from .segments.predecessor import matching_original
                record = matching_original(self,(feed_id,ident,digest),record)
            existing = self.stage(record, bool(conflict))
            if event['strong'] or event['marker'] or not self.continuous:
                self.db.execute('INSERT INTO seen VALUES(?,?,?,?,?,?)',
                                (existing, feed_id, ident, digest, event['strong'], record['local_timestamp']))
            if conflict and not self.continuous:
                self.db.executemany('INSERT OR IGNORE INTO protected_seq VALUES(?)', [(n,) for n in [existing,*conflict]])
            if event.get('variant') and (event['strong'] or not self.continuous):
                v = event['variant']; self.db.execute('INSERT INTO variants VALUES(?,?,?)', (existing, v['digest'], v['category']))
            if event['marker']:
                m = event['marker']
                self.db.execute('INSERT INTO edges VALUES(?,?,?,?,?,?)',
                                (existing, feed, m['u'], m['previous'], m['first'], m['reset']))
        if self.continuous:
            self.archive.record(worker,feed_id,existing,self.input_seq,duplicate)
            if record.get('archive_warmup'):
                self.archive.snapshot(record,existing)
            if not duplicate and not conflict and event.get('trade_clock'):
                tid,stamp = event['trade_clock']
                if record['local_timestamp'] - stamp > WINDOW_US:
                    self.notice('late_trade',feed=feed,trade_id=tid,seq=existing,trade_us=stamp,received_us=record['local_timestamp'])
        else:
            self.evidence.record(existing, worker, event, feed_id, self.input_seq, duplicate)

    def classify_conflict(self, worker, feed, versions, event):
        # 同一 ID 可能已有多個變體；任何相符的內容基線都能辨認發布欄位差異。
        # 逐一與先前版本比較，將已知的發布時間差異與其他內容衝突分類。
        for previous in versions:
            category = self.variant_category(event,previous)
            if category != 'native_content_conflict':
                break
        created = time.time()
        if category in ('publication_timestamp_variant', 'rolling_statistics_variant'):
            # 與逐筆衝突及原文在同一次交易計數，輸入重送不會重複計入摘要。
            record = event['record']
            self.db.execute('INSERT INTO variant_notice_counts VALUES(?,?,?,?,1) '
                            'ON CONFLICT(minute,market,channel,category) DO UPDATE SET total=total+1',
                            (int(created // 60), record['exchange'], record['channel'], category))
        else:
            from .window import changed_fields
            fields = changed_fields(self,previous,event['record'])
            if self.continuous:
                self.db.execute('INSERT INTO conflict_fields VALUES(?,?)',(self.sequence+1,stable_json(fields)))
            self.notice('content_conflict',worker=worker,feed=feed,previous_seq=previous,seq=self.sequence+1,
                        category=category,changed_fields=fields)
        self.db.execute('INSERT INTO conflicts VALUES(?,?,?,?,?)',(feed,created,previous,self.sequence+1,category))
        return category

    def variant_category(self, event, previous):
        # 舊索引沒有分類指紋時仍視為一般衝突，不推測未保存的欄位。
        # 回傳衝突類別供稽核，實際保留的原文由合併流程寫入。
        variant = event.get('variant')
        old = self.db.execute('SELECT digest,category FROM variants WHERE seq=?', (previous,)).fetchone()
        if not old and not self.continuous:
            old = self.db.execute('SELECT digest,category FROM archive.variants WHERE seq=?', (previous,)).fetchone()
        if variant and old and old[0] == variant['digest']: return variant['category']
        return 'native_content_conflict'

    def stage(self, record, conflict=False):
        # 對外 session 是邏輯市場／商品，不隨 A/B 換代；原生內容與收訊時間不變。
        self.sequence += 1; sequence = self.sequence
        if sequence==1 and self.continuous:
            self.db.execute("INSERT OR IGNORE INTO totals VALUES('first_received_us',?)",(record['local_timestamp'],))
        clean = {k: v for k, v in record.items() if k not in ('worker_id', 'boot_id', 'seq')}
        clean.update(seq=sequence, session=f'merged:{record["exchange"]}:{record["symbol"]}',
                     merged=True, merge_schema_version=3, source_session=record.get('session'))
        if 'archive_ref' in clean:
            clean.pop('raw')
        if conflict: clean['content_conflict'] = True
        # 將待寫紀錄放入 outbox，讓索引交易與稍後的 JSONL 寫入可接續。
        self.db.execute('INSERT INTO outbox VALUES(?,?)', (sequence, stable_json(clean)))
        return sequence

    def session_fault(self,worker,record,reason):
        # 群組仍在收訊時也能回報原生序號或解析異常，交接只針對同一實際會話。
        # 將異常連同 worker、來源與 session 留存，供追查異常來源。
        if worker!='__merged__' and record.get('kind')=='ws':
            self.db.execute('INSERT OR REPLACE INTO session_faults VALUES(?,?,?,?,?)',
                            (worker,key(record),record.get('session',''),reason,time.time()))

    def observe_marker(self, worker, event):
        # 只使用 adapter 宣告的前序規則；不建立訂單簿或推測無連續語義的 ID。
        # 保留來源提供的前後更新關係，核對另一副本是否補齊缺口。
        marker = event['marker']
        if marker is None: return
        record = event['record']; feed = key(record); session = record.get('session', '')
        if self.continuous and worker!='__merged__':
            self.db.execute('INSERT OR REPLACE INTO marker_times VALUES(?,?,?,?)',(worker,feed,session,record['local_timestamp']))
        old = self.db.execute('SELECT session,u FROM markers WHERE worker=? AND feed=? AND session=?', (worker, feed,session)).fetchone()
        if worker == '__merged__' and old and event['snapshot']: return
        if old and old[0] == session and not marker['reset'] and marker['u'] > old[1]:
            gap = marker['previous'] is not None and marker['previous'] != old[1]
            if marker['previous'] is None and marker['first'] is not None: gap = marker['first'] > old[1] + 1
            if gap:
                self.session_fault(worker,record,'sequence_gap')
                self.db.execute('INSERT INTO gaps(worker,feed,start_u,end_u,created) VALUES(?,?,?,?,?)',
                                (worker, feed, old[1], marker['u'], time.time()))
                self.notice('worker_sequence_gap', worker=worker, feed=feed, previous=old[1], current=marker['u'])
        if not old or old[0] != session or marker['reset'] or marker['u'] > old[1]:
            self.db.execute('INSERT OR REPLACE INTO markers VALUES(?,?,?,?)', (worker, feed, session, marker['u']))

    def output_path(self, day, received):
        # 目錄依原始接收日分開，檔名的序號仍沿用全 run 提交順序。
        self.recover_output()
        written, path, offset, opened = self.db.execute('SELECT written,path,offset,opened FROM output').fetchone()
        if path and (Path(path).parent.name != day or time.time() - opened >= self.options['segment_seconds']):
            self.seal()
            path = None
        if not path:
            directory = self.root / 'raw' / day
            if not directory.exists():
                directory.mkdir()
                sync_directory(directory.parent)
            name = f'{written + 1:012d}_{utc(received, "%Y-%m-%dT%H%M%S")}.jsonl.part'
            path = f'raw/{day}/{name}'
            with self.db:
                self.db.execute('UPDATE output SET path=?,offset=0,opened=? WHERE id=1', (path, time.time()))
            offset = 0
        # 回傳目前可寫的檔案和已提交的位元組偏移，寫入端從該處接續。
        return self.root / path, offset

    def flush(self):
        # 即使單批跨日或交錯遲到，每個已發布分段也只能含一個接收日。
        # 從 outbox 依正式序號取行，同一批的日期切換也會引發分段。
        query = ('SELECT o.seq,o.payload,s.received FROM outbox o LEFT JOIN seen s ON s.seq=o.seq ORDER BY o.seq')
        rows = self.db.execute(query).fetchall()
        for _, group in groupby(rows, key=self.receive_day_number):
            batch = list(group)
            received = self.receive_time(batch[0])
            self.write_segment(batch, utc(received), received)

    @staticmethod
    def receive_time(row):
        # 若去重索引已封存，待交付原文仍足以復原其接收時間。
        # 優先取索引中的微秒時間，缺欄時解碼 payload 的 local_timestamp。
        return row[2] if row[2] is not None else json.loads(row[1])['local_timestamp']

    def receive_day_number(self, row):
        # 以整數微秒切在 UTC 午夜，正常高流量路徑無須逐筆格式化日期。
        # 用日編號判斷相鄰提交是否同日，真正開檔時才建立日期字串。
        return self.receive_time(row) // 86_400_000_000

    def write_segment(self, rows, day, received):
        # 每組先同步 JSONL 再更新偏移；跨日寫入失敗時可從剩餘 outbox 接續。
        # 先截回已確認的偏移並同步新位元組，再用交易移除已寫入的 outbox 列。
        path, offset = self.output_path(day, received)
        exists = path.exists()
        with path.open('r+b' if exists else 'w+b') as handle:
            handle.truncate(offset); handle.seek(offset)
            for _, payload, _ in rows: handle.write((payload + '\n').encode())
            handle.flush(); os.fsync(handle.fileno()); position = handle.tell()
        if not exists:
            sync_directory(path.parent)
        with self.db:
            self.db.execute('UPDATE output SET written=?,offset=? WHERE id=1', (rows[-1][0], position))
            self.db.execute('DELETE FROM outbox WHERE seq<=?', (rows[-1][0],))

    def sealed_cursor(self):
        # 靜默期間仍封存已到期的最後一段，按需匯出不必等待下一筆行情。
        path, opened = self.db.execute('SELECT path,opened FROM output').fetchone()
        if path and (time.time() - opened >= self.options['segment_seconds'] or
                     Path(path).parent.name != utc(time.time_ns() // 1000)):
            self.seal()
        # 回傳已封存的最高序號，匯出端以它限制可讀範圍。
        return self.db.execute('SELECT coalesce(max(last_seq),0) FROM segments').fetchone()[0]

    def seal(self):
        # 完成段才能交給歸檔器；已提交偏移以外的尾端不可發布。
        path, offset = self.db.execute('SELECT path,offset FROM output').fetchone()
        if not path: return
        target = self.root / path
        if not offset:
            # 開檔後首批尚未提交，不發布空段或未確認的尾端。
            target.unlink(missing_ok=True)
            with self.db:
                self.db.execute('UPDATE output SET path=NULL,offset=0 WHERE id=1')
            return
        if not target.exists():
            self.recover_output()
            return
        with target.open('r+b') as handle:
            handle.truncate(offset); handle.flush(); os.fsync(handle.fileno())
        # 把已同步的 .part 原子改名後才登記位置；空段可直接移除。
        os.replace(target, target.with_suffix(''))
        sync_directory(target.parent)
        with self.db:
            written = self.db.execute('SELECT written FROM output').fetchone()[0]
            name = target.with_suffix('').relative_to(self.root / 'raw').as_posix()
            self.db.execute('INSERT OR IGNORE INTO segments(name,first_seq,last_seq) VALUES(?,?,?)', (name, first_seq(name), written))
            self.db.execute('UPDATE output SET path=NULL,offset=0 WHERE id=1')

    def cursor(self, worker):
        # 只在已恢復 outbox 的 store 對外提供已確認游標。
        # 從未提交過的 worker 回傳零，第一次重播即可從本地序號一開始。
        row = self.db.execute('SELECT cursor FROM inputs WHERE worker=?', (worker,)).fetchone()
        return row[0] if row else 0

    def close(self):
        # 正常停止時完成最後一段，保留索引讓下輪合併接續。
        self.flush(); self.seal()
        self.queue_variant_summaries()
        self.drain_notices(); self.db.close()
