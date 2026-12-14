"""待交付緩衝與 A/B 合併提交日誌；確認必須晚於正式 JSONL 持久化。"""
import logging
import os
from pathlib import Path
import sqlite3
import time
from common import LOG, utc
from .raw import StorageError
from .window import WINDOW_US
from ..runtime.redundancy import stable_json, source_inventory
from ..runtime.replicas.replica_protocol import Decoder
from .archive.retention import IndexArchive

from ..runtime.replicas.evidence import Evidence
from .schema import SCHEMA, database, disk_guard
from .spool import DurableSpool
from .outbox import Outbox
from .replica_decisions import ReplicaDecisions


class Spool(DurableSpool):
    def __init__(self, root, options):
        # 舊介面保留可替換的連線工廠，測試與故障復原走同一條路徑。
        super().__init__(root,options,database)


class MergeStore(ReplicaDecisions, Outbox):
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
