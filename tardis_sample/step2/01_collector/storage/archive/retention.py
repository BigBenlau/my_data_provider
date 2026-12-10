"""已提交資料的無損封存；歷史去重證據不設刪除期限。"""
import os
import shutil
from pathlib import Path
import time


def sync_directory(path):
    # 檔名發布與移除也需持久化，避免僅同步檔案內容留下崩潰窗口。
    # 對父目錄的檔案描述符呼叫 fsync，使建立、改名和刪除可持久保存。
    descriptor = os.open(path, os.O_RDONLY)
    try: os.fsync(descriptor)
    finally: os.close(descriptor)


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
            db.execute("CREATE INDEX IF NOT EXISTS archive.futures_depth_children ON edges(feed,previous,u) "
                       "WHERE reset=0 AND previous<u AND feed GLOB 'binance-futures/*/depth@0ms'")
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
        # 搬移一頁並回報符合期限的筆數。
        return self.scan_page(seconds,limit)['eligible']

    def maintain(self, options):
        # 原文合併與驗證先完成，餘下按時間預算進行多頁搬移，停機後從提交游標繼續。
        budget = options.get('index_maintenance_seconds',5)
        deadline = time.monotonic()+budget
        age,limit = options['index_hot_seconds'],options['archive_batch_size']
        stats = dict(pages=0,scanned=0,eligible=0,copied=0,removed=0,held=0)
        while True:
            page = self.scan_page(age,limit,refresh_holds=stats['pages']==0)
            for key in ('scanned','eligible','copied','removed','held'):
                stats[key] += page[key]
            stats.update(pages=stats['pages']+1,cursor=page['cursor'],upper_seq=page['upper_seq'])
            if page['done'] or time.monotonic()>=deadline:
                break
        cutoff = (time.time()-age)*1e6
        oldest = self.db.execute('SELECT received FROM main.seen WHERE received<? AND '
                                 'NOT EXISTS (SELECT 1 FROM observations o WHERE o.seq=seen.seq) '
                                 'ORDER BY received LIMIT 1',(cutoff,)).fetchone()
        stats.update(sweep_complete=page['done'],oldest_eligible_us=oldest[0] if oldest else None,
                     free_bytes=shutil.disk_usage(self.root).free,
                     backlog=not page['done'] or bool(oldest),
                     elapsed_seconds=max(0,time.monotonic()-deadline+budget))
        return stats
