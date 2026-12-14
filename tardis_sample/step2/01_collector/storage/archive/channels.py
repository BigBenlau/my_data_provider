"""將已合併分段追加到每個 UTC 接收日的混合 gzip，讀回校驗後才回收。"""
from contextlib import closing, contextmanager, ExitStack
from datetime import datetime, timezone
import fcntl
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import time

from common.contracts import CATALOG
from common import LOG
from common.channel_archive import archive_db, compressed_digest, merged_lines, read_catalog, source_members
from common.segments import open_sealed
from .retention import sync_directory

SCHEMA = CATALOG + """
CREATE TABLE IF NOT EXISTS sources(name TEXT PRIMARY KEY,first INTEGER UNIQUE,last INTEGER UNIQUE,digest TEXT,cleaned INTEGER DEFAULT 0);
CREATE INDEX IF NOT EXISTS pending_cleanup ON sources(first) WHERE cleaned=0;
CREATE TABLE IF NOT EXISTS days(day TEXT PRIMARY KEY,bytes INTEGER,rows INTEGER,first INTEGER,last INTEGER);
CREATE TABLE IF NOT EXISTS members(source TEXT,path TEXT,start INTEGER,size INTEGER,rows INTEGER,digest TEXT,compressed_digest TEXT,
 PRIMARY KEY(source,path,start)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS member_feeds(path TEXT,start INTEGER,market TEXT,channel TEXT,symbol TEXT,
 first INTEGER,last INTEGER,rows INTEGER,PRIMARY KEY(path,start,market,channel,symbol)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS identity(run TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS verified(seq INTEGER PRIMARY KEY,through_us INTEGER);
CREATE INDEX IF NOT EXISTS verified_time ON verified(through_us,seq);
"""


def directory(path):
    # 首次建立的每一層目錄都同步父目錄，避免已提交的目錄缺失。
    if not path.is_dir():
        directory(path.parent)
        path.mkdir(exist_ok=True)
        sync_directory(path.parent)


@contextmanager
def publication(root):
    # 每個 run 僅序列化歸檔發布，收集端和重播端不取得這把鎖。
    directory(root / 'archive')
    with (root / 'archive' / '.writer.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def catalog(root, run_id):
    # 獨立目錄只包含分卷、成員偏移與收據，避免與行情寫入爭用交易。
    path = archive_db(root)
    directory(path.parent)
    db = sqlite3.connect(path)
    try:
        db.execute('PRAGMA synchronous=FULL')
        db.executescript(SCHEMA)
        with db:
            db.execute('INSERT INTO identity SELECT ? WHERE NOT EXISTS (SELECT 1 FROM identity)', (run_id,))
        if db.execute('SELECT run FROM identity').fetchone() != (run_id,):
            raise ValueError('archive belongs to another run')
        return db
    except BaseException:
        db.close()
        raise


class DailyMember:
    def __init__(self, root, db, day, first):
        # 同一天共用一個 gzip；只保留收據確認過的前綴，崩潰留下的尾端可重寫。
        row = db.execute('SELECT bytes FROM days WHERE day=?', (day,)).fetchone()
        self.day, self.first = day, first
        self.start = row[0] if row else 0
        self.path = day + '.jsonl.gz'
        target = root / 'archive' / self.path
        directory(target.parent)
        self.raw = target.open('r+b' if target.exists() else 'x+b')
        try:
            if self.raw.seek(0, os.SEEK_END) < self.start:
                raise OSError(f'committed archive truncated: {self.path}')
            self.raw.truncate(self.start)
            self.raw.seek(self.start)
            self.stream = gzip.GzipFile(filename='', mode='wb', fileobj=self.raw, compresslevel=1, mtime=0)
        except BaseException:
            self.raw.close()
            raise
        self.digest = hashlib.sha256()
        self.rows = 0
        self.feeds = {}

    def add(self, seq, line, record):
        # 原始行不重新序列化；實際來源及範圍保留在目錄，缺檔時仍能定位商品。
        self.stream.write(line)
        self.digest.update(line)
        self.rows += 1
        feed = record['exchange'], record['channel'], record['symbol']
        first, _, count = self.feeds.get(feed, (seq, seq, 0))
        self.feeds[feed] = first, seq, count + 1
        self.last = seq

    def close(self):
        # gzip 封尾、同步資料與檔名，再允許發布成員位址。
        try:
            self.stream.close()
            self.raw.flush()
            os.fsync(self.raw.fileno())
            self.end = self.raw.tell()
            self.compressed = compressed_digest(self.raw,self.start,self.end-self.start)
            sync_directory(Path(self.raw.name).parent)
        finally:
            self.raw.close()

    def entry(self):
        # 此範圍內最多只有一個封好的 gzip 成員。
        return self.path, self.start, self.end-self.start, self.rows, self.digest.hexdigest(), self.compressed

    def commit(self, db, source):
        # 總量及每個輸入的精確範圍與來源收據在同一交易發布。
        db.execute('INSERT INTO members VALUES(?,?,?,?,?,?,?)', (source, *self.entry()))
        db.executemany('INSERT INTO member_feeds VALUES(?,?,?,?,?,?,?,?)',
                       ((self.path, self.start, *feed, *span) for feed, span in self.feeds.items()))
        db.execute('INSERT INTO days VALUES(?,?,?,?,?) ON CONFLICT(day) DO UPDATE SET '
                   'bytes=excluded.bytes,rows=days.rows+excluded.rows,last=excluded.last',
                   (self.day, self.end, self.rows, self.first, self.last))


def split_source(root, db, source, first, last):
    # 按每筆實際的 UTC 接收日追加，新舊日期交錯時仍維持各日的原始 seq。
    members = {}
    digest = hashlib.sha256()
    expected = first
    with open_sealed(root, source) as stream, ExitStack() as stack:
        for line in stream:
            record = json.loads(line)
            if type(record.get('seq')) is not int or record['seq'] != expected or not line.endswith(b'\n'):
                raise ValueError(f'invalid sealed sequence: {source} expected={expected}')
            day = datetime.fromtimestamp(record['local_timestamp']//1_000_000, timezone.utc).date().isoformat()
            if day not in members:
                members[day] = DailyMember(root, db, day, expected)
                stack.callback(members[day].close)
            members[day].add(expected, line, record)
            expected += 1
            digest.update(line)
    if expected != last+1 or not members:
        raise ValueError(f'truncated sealed segment: {source}')
    return list(members.values()), digest.hexdigest()


def verify(root, members, first, last, expected_digest):
    # 重新開啟磁碟上的分卷，跨頻道按正式 seq 歸併後逐位元組比對輸入。
    actual = hashlib.sha256()
    count = 0
    from common.legacy_archive import References
    info = json.loads((root/'manifest.json').read_bytes()).get('predecessor')
    with closing(References(root,info)) as refs, closing(merged_lines(root / 'archive', members, check_compressed=True)) as lines:
        for line in lines:
            if info and b'"archive_ref":' in line:
                refs.resolve(json.loads(line))
            actual.update(line)
            count += 1
    if count != last-first+1 or actual.hexdigest() != expected_digest:
        raise OSError(f'archive sequence or SHA-256 mismatch: {first}..{last}')


def verify_range(root, after, through, progress=None):
    # 上一輪已提交但未回收的 worker 重新查證磁碟上的正式輸出後才可刪除。
    manifest = json.loads((root/'manifest.json').read_bytes())
    with read_catalog(archive_db(root), manifest['run_id']) as db:
        end = after
        for name, first, last, digest in db.execute(
                'SELECT name,first,last,digest FROM sources WHERE last>? AND first<=? ORDER BY first',(after,through)):
            if first > end+1:
                raise OSError(f'gap in verified output after seq {end}')
            if last<=manifest.get('predecessor',{}).get('prefix',0):
                from common.legacy_archive import verified
                with verified(root,manifest['predecessor'],name,(first,last,digest)):
                    pass
            else:
                verify(root,source_members(db,name),first,last,digest)
            end = last
            if progress:
                progress('recheck', last)
        if end < through:
            raise OSError(f'missing archived output through seq {through}')


def source_paths(root, source):
    # 只有 raw 直屬或日期子目錄內的完整序號檔名可讀取與回收。
    if not re.fullmatch(r'(?:[0-9]{4}-[0-9]{2}-[0-9]{2}/)?[0-9]+(?:_[A-Za-z0-9_.-]+)?\.jsonl',source):
        raise ValueError(f'invalid sealed source name: {source!r}')
    base = (root/'raw').resolve()
    paths = [base/source, base/(source+'.gz')]
    if base != root/'raw' or any(p.resolve() != p for p in paths):
        raise ValueError(f'invalid sealed source path: {source}')
    return paths


def archive_source(root, db, source, first, last):
    # 原文讀回核對後，才可在同一交易發布來源、每日增量與其收據。
    members, digest = split_source(root, db, source, first, last)
    verify(root, [member.entry() for member in members], first, last, digest)
    with db:
        for member in members:
            member.commit(db, source)
        db.execute('INSERT INTO sources(name,first,last,digest) VALUES(?,?,?,?)', (source, first, last, digest))


def clean_sources(root, db, state, just_verified=None):
    # 提交後中斷可從收據重做；只移除該收據涵蓋的正式混合暫存檔。
    for source, first, last, digest in db.execute('SELECT name,first,last,digest FROM sources WHERE cleaned=0 ORDER BY first'):
        entries = source_members(db,source)
        if source != just_verified:
            verify(root, entries, first, last, digest)
        for path in source_paths(root,source):
            if path.exists():
                path.unlink()
                sync_directory(path.parent)
        with state:
            state.execute('UPDATE segments SET compressed=2 WHERE name=?',(source,))
        with db:
            db.execute('UPDATE sources SET cleaned=1 WHERE name=?',(source,))


def archive_run(root, buffer_seconds=300, limit=64, *, progress=None):
    # 跨程序共用同一發布者；工作僅接受已封尾且超過緩衝時間的分段。
    if type(buffer_seconds) is not int or not 180 <= buffer_seconds <= 300:
        raise ValueError('archive buffer must be 180..300 seconds')
    root = Path(root).resolve()
    manifest = json.loads((root/'manifest.json').read_text())
    if (manifest.get('schema_version') != 3 or manifest.get('archive_layout_version') != 2
            or manifest.get('capture_mode') != 'sealed_workers'):
        raise ValueError('daily archive layout required; finish older runs with their original release')
    count = 0
    state_path = (root/'_state/merge.sqlite').as_uri() + '?mode=rw'
    with publication(root), closing(catalog(root, manifest['run_id'])) as db, closing(sqlite3.connect(state_path, uri=True)) as state:
        clean_sources(root,db,state)
        cursor = db.execute('SELECT coalesce(max(last),0) FROM sources').fetchone()[0]
        previous = cursor
        query = ('SELECT s.name,s.first_seq,s.last_seq,a.closed FROM segments s LEFT JOIN sealed_at a USING(name) '
                 'WHERE s.last_seq>? ORDER BY s.last_seq LIMIT ?')
        for name, first, last, closed in state.execute(query, (cursor,limit)).fetchall():
            if closed is None:
                raise ValueError(f'missing seal timestamp: {name}')
            if first != cursor+1 or not name.endswith('.jsonl'):
                raise ValueError(f'missing or unsealed archive input after seq={cursor}: {name}')
            source_paths(root,name)
            archive_source(root,db,name,first,last)
            if progress:
                progress('archive', last)
            clean_sources(root,db,state,name)
            count += 1
            cursor = last
    if count:
        LOG.info('event=daily_archive_verified segments=%d through_seq=%d',count,cursor)
    return dict(segments=count, verified_through_seq=cursor, previous_verified_seq=previous)
