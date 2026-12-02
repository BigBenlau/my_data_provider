"""已提交資料的無損封存；歷史去重證據不設刪除期限。"""
from common.segments import checksum
import gzip
import hashlib
import os
import shutil
import sqlite3
from pathlib import Path
import time


def sync_directory(path):
    # 檔名發布與移除也需持久化，避免僅同步檔案內容留下崩潰窗口。
    # 對父目錄的檔案描述符呼叫 fsync，使建立、改名和刪除可持久保存。
    descriptor = os.open(path, os.O_RDONLY)
    try: os.fsync(descriptor)
    finally: os.close(descriptor)


def compress_segment(path):
    # 驗證解壓雜湊並持久發布後才移除原檔；中途失敗保留原始資料。
    # 原件與解壓後的 SHA-256 相同才發布 .gz 檔，之後才可刪原件。
    if not path.exists():
        if not path.with_suffix(path.suffix + '.gz').exists(): raise FileNotFoundError(path)
        return
    temporary = path.with_suffix(path.suffix + '.gz.tmp'); target = path.with_suffix(path.suffix + '.gz')
    original = hashlib.sha256()
    with path.open('rb') as source, temporary.open('wb') as destination:
        with gzip.GzipFile(filename='', mode='wb', fileobj=destination, compresslevel=1, mtime=0) as compressed:
            for block in iter(lambda: source.read(1024 * 1024), b''):
                original.update(block); compressed.write(block)
        destination.flush(); os.fsync(destination.fileno())
    verified = hashlib.sha256()
    with gzip.open(temporary, 'rb') as source:
        for block in iter(lambda: source.read(1024 * 1024), b''): verified.update(block)
    if original.digest() != verified.digest(): raise OSError('compressed segment checksum mismatch')
    os.replace(temporary, target); sync_directory(path.parent)
    path.unlink(); sync_directory(path.parent)


def compress_ready(root, limit=8):
    # 壓縮只處理已封段的原文；獨立連線不使用 supervisor 的收訊鎖或 CSV 游標。
    # 從 segments 取有限批次，更新壓縮註記與摘要，回傳本輪完成數。
    db = sqlite3.connect(Path(root) / '_state' / 'merge.sqlite', timeout=30)
    try:
        db.execute('PRAGMA synchronous=FULL')
        names = db.execute('SELECT name FROM segments WHERE compressed=0 ORDER BY first_seq LIMIT ?', (limit,)).fetchall()
        for (name,) in names:
            compress_segment(Path(root) / 'raw' / name)
            zipped = Path(root)/'raw'/(name+'.gz')
            digest = checksum(zipped)
            with db:
                db.execute('UPDATE segments SET compressed=1 WHERE name=?', (name,))
                db.execute('UPDATE sealed_at SET bytes=?,digest=? WHERE name=?',(zipped.stat().st_size,digest,name))
        return len(names)
    finally:
        db.close()


class IndexArchive:
    """熱索引有界搬移至歷史索引；遲到副本仍可查證，不用 TTL 忽略事件。"""
    tables = ('seen', 'edges', 'variants')

    def __init__(self, db, root, evidence):
        # 複製與刪除分成兩次耐久交易，跨資料庫崩潰最多留下重複索引。
        # 將歷史資料庫掛入 archive schema，讓熱索引與封存索引都能用 SQL 查詢。
        self.db = db
        self.evidence = evidence
        self.root = Path(root)
        db.execute('ATTACH DATABASE ? AS archive', (str(Path(root) / '_state' / 'index_archive.sqlite'),))
        db.execute('PRAGMA archive.journal_mode=WAL'); db.execute('PRAGMA archive.synchronous=FULL')
        db.execute('PRAGMA archive.cache_size=-8192')
        with db:
            for table in self.tables:
                db.execute(f'CREATE TABLE IF NOT EXISTS archive.{table} AS SELECT * FROM main.{table} WHERE 0')
                keys = 'seq'
                db.execute(f'CREATE UNIQUE INDEX IF NOT EXISTS archive.{table}_key ON {table}({keys})')
            db.execute('CREATE INDEX IF NOT EXISTS archive.event_lookup ON seen(feed,ident,digest)')
            db.execute('CREATE INDEX IF NOT EXISTS archive.edge_lookup ON edges(feed,u)')
            db.execute('CREATE TABLE IF NOT EXISTS index_sweep(id INTEGER PRIMARY KEY,cursor INTEGER,upper_seq INTEGER)')
            db.execute('INSERT OR IGNORE INTO index_sweep VALUES(1,0,0)')
            db.execute('CREATE INDEX IF NOT EXISTS hot_received ON seen(received)')
        db.execute('CREATE TEMP VIEW IF NOT EXISTS all_edges AS SELECT * FROM main.edges UNION SELECT * FROM archive.edges')
        self.has_seen = bool(db.execute('SELECT 1 FROM archive.seen LIMIT 1').fetchone())

    def holds(self,cutoff):
        # 只有實際到期的明細才讀取各副本的交付區間。
        # 若 spool 仍有相交區間，搬移時需要保留該範圍的明細。
        if not self.db.execute('SELECT 1 FROM observations WHERE observed<? LIMIT 1',(cutoff,)).fetchone():
            return
        from ..pending_ranges import collect
        ranges = collect(self.root/'_spool',cutoff)
        if not ranges and not self.db.execute('SELECT 1 FROM pending_evidence LIMIT 1').fetchone():
            return
        with self.db:
            self.db.execute('DELETE FROM pending_evidence')
            self.db.executemany('INSERT INTO pending_evidence SELECT id,?,? FROM feed_names WHERE name=?',
                                [(first-5,last+5,name) for name,first,last in ranges])

    def scan_page(self, seconds, limit, *, refresh_holds=True):
        # 每一輪凍結上界；刪除與游標一起提交，中斷只會重做同一頁。
        if limit < 1:
            raise ValueError('index page size must be positive')
        now = time.time()
        if refresh_holds:
            self.holds(now-86400)
        floor, end = self.db.execute('SELECT cursor,upper_seq FROM index_sweep WHERE id=1').fetchone()
        if not end:
            end = self.db.execute('SELECT written FROM output').fetchone()[0]
        self.db.execute('CREATE TEMP TABLE IF NOT EXISTS moving(seq INTEGER PRIMARY KEY)')
        due = self.db.execute('SELECT 1 FROM main.seen WHERE received<? LIMIT 1',((now-seconds)*1e6,)).fetchone()
        scanned,upper = (0,None)
        if due:
            scanned,upper = self.db.execute('SELECT count(*),max(seq) FROM (SELECT seq FROM main.seen '
                                           'WHERE seq>? AND seq<=? ORDER BY seq LIMIT ?)',(floor,end,limit)).fetchone()
        done = scanned < limit or upper == end
        with self.db:
            self.db.execute('DELETE FROM moving')
            self.db.execute('INSERT INTO moving SELECT seq FROM main.seen WHERE seq>? AND seq<=? AND received<?',
                            (floor,upper,(now-seconds)*1e6))
            copied = 0
            for table in self.tables:
                inserted = self.db.execute(f'INSERT OR IGNORE INTO archive.{table} SELECT * FROM main.{table} WHERE seq IN moving').rowcount
                if table=='seen':
                    copied = inserted
                if self.db.execute(f'SELECT * FROM main.{table} WHERE seq IN moving EXCEPT '
                                   f'SELECT * FROM archive.{table} WHERE seq IN moving LIMIT 1').fetchone():
                    raise ValueError(f'history index content mismatch: {table}')
        eligible = self.db.execute('SELECT count(*) FROM moving').fetchone()[0]
        self.has_seen |= bool(eligible)
        with self.db:
            self.evidence.summarize(now-86400,limit)
            self.db.execute('DELETE FROM moving WHERE EXISTS (SELECT 1 FROM observations o WHERE o.seq=moving.seq)')
            removed = 0
            if eligible:
                for table in self.tables:
                    changed = self.db.execute(f'DELETE FROM main.{table} WHERE seq IN moving').rowcount
                    if table == 'seen':
                        removed = changed
            cursor = 0 if done else upper
            self.db.execute('UPDATE index_sweep SET cursor=?,upper_seq=? WHERE id=1',(cursor,0 if done else end))
        return dict(scanned=scanned,eligible=eligible,copied=copied,removed=removed,held=eligible-removed,cursor=cursor,upper_seq=end,done=done)

    def move(self, seconds, limit=2000):
        # 舊主管每次移一頁，沿用原有筆數回傳約定。
        return self.scan_page(seconds,limit)['eligible']

    def maintain(self, options, cold):
        # 原文合併與驗證先完成，餘下按時間預算進行多頁搬移，停機後從提交游標繼續。
        budget = options.get('index_maintenance_seconds',5)
        deadline = time.monotonic()+budget
        age,limit = options['index_hot_seconds'],options['archive_batch_size']
        stats = dict(pages=0,scanned=0,eligible=0,copied=0,removed=0,held=0,cold_rows=0)
        hot_done, cold_done = False, not cold.binding
        while True:
            if not hot_done:
                page = self.scan_page(age,limit,refresh_holds=stats['pages']==0)
                for key in ('scanned','eligible','copied','removed','held'):
                    stats[key] += page[key]
                stats.update(pages=stats['pages']+1,cursor=page['cursor'],upper_seq=page['upper_seq'])
                hot_done = page['done']
            if cold.binding and not stats.get('cold_error'):
                try:
                    batch = cold.prepare(limit,released_only=True)
                    if batch:
                        cold.copy_index(batch)
                        cold.finish(batch)
                        stats['cold_rows'] += len(batch['seen'])
                    cold_done = not batch or len(batch['seen']) < limit
                except (OSError,sqlite3.Error,ValueError) as exc:
                    stats['cold_error'] = str(exc)
                    cold_done = True
            if hot_done and cold_done or time.monotonic()>=deadline:
                break
        cutoff = (time.time()-age)*1e6
        oldest = self.db.execute('SELECT received FROM main.seen WHERE received<? AND '
                                 'NOT EXISTS (SELECT 1 FROM observations o WHERE o.seq=seen.seq) '
                                 'ORDER BY received LIMIT 1',(cutoff,)).fetchone()
        stats.update(sweep_complete=hot_done,oldest_eligible_us=oldest[0] if oldest else None,
                     free_hot_bytes=shutil.disk_usage(self.root).free,
                     backlog=not hot_done or bool(oldest) or not cold_done or bool(stats.get('cold_error')),
                     elapsed_seconds=max(0,time.monotonic()-deadline+budget))
        return stats
