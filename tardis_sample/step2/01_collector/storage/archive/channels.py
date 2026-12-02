"""將已封存的正式分段追加到每日原生 channel gzip，校驗後才回收原檔。"""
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

from common import LOG, atomic_json
from common.channel_archive import archive_db, compressed_digest, merged_lines, source_members
from common.segments import archive_entries, open_sealed, volume
from .cold import copy_file
from .retention import sync_directory

SCHEMA = """
CREATE TABLE IF NOT EXISTS sources(name TEXT PRIMARY KEY,first INTEGER UNIQUE,last INTEGER UNIQUE,digest TEXT,cleaned INTEGER DEFAULT 0);
CREATE INDEX IF NOT EXISTS pending_cleanup ON sources(first) WHERE cleaned=0;
CREATE TABLE IF NOT EXISTS parts(path TEXT PRIMARY KEY,day TEXT,market TEXT,channel TEXT,part INTEGER,
 bytes INTEGER,rows INTEGER,first INTEGER,last INTEGER,UNIQUE(day,market,channel,part));
CREATE TABLE IF NOT EXISTS members(source TEXT,path TEXT,start INTEGER,size INTEGER,rows INTEGER,digest TEXT,compressed_digest TEXT,
 PRIMARY KEY(source,path,start)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS member_symbols(path TEXT,start INTEGER,symbol TEXT,first INTEGER,last INTEGER,
 PRIMARY KEY(path,start,symbol)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS identity(run TEXT PRIMARY KEY);
"""
PART_BYTES = 1024**3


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


def partition(record):
    # 直接使用接收時鐘與原生市場、頻道，不依商品或 mapper 輸出分檔。
    market, channel = record['exchange'], record['channel']
    if not all(isinstance(s, str) and re.fullmatch(r'[a-zA-Z0-9_@.-]+', s) and s not in ('.','..')
               for s in (market, channel)):
        raise ValueError(f'invalid native partition: {market!r}/{channel!r}')
    day = datetime.fromtimestamp(record['local_timestamp']//1_000_000, timezone.utc).date().isoformat()
    return day, market, channel


class ChannelMember:
    def __init__(self, root, db, key, seq, part_bytes):
        # 從已確認偏移開始新 gzip 成員，截去前次崩潰的孤立尾端。
        day, market, channel = key
        row = db.execute('SELECT part,bytes FROM parts WHERE day=? AND market=? AND channel=? ORDER BY part DESC LIMIT 1', key).fetchone()
        part, self.start = row or (1, 0)
        if self.start >= part_bytes:
            part, self.start = part + 1, 0
        self.path = f'{day}/{market}/{market}_{channel}_{day}_p{part:03d}.jsonl.gz'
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
        self.symbols = {}
        self.key, self.part, self.first = key, part, seq

    def add(self, seq, line, symbol):
        # 保存原序列化位元組，同時建立每個頻道的獨立校驗值。
        self.stream.write(line)
        self.digest.update(line)
        self.rows += 1
        first, _ = self.symbols.get(symbol, (seq,seq))
        self.symbols[symbol] = first,seq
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
        db.executemany('INSERT INTO member_symbols VALUES(?,?,?,?,?)',
                       ((self.path,self.start,symbol,*span) for symbol,span in self.symbols.items()))
        db.execute('INSERT INTO parts VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(path) DO UPDATE SET '
                   'bytes=excluded.bytes,rows=parts.rows+excluded.rows,last=excluded.last',
                   (self.path,*self.key,self.part,self.end,self.rows,self.first,self.last))


def split_source(root, db, source, first, last, part_bytes):
    # 每個來源只掃一次；原始序號必須連續，未封段檔不會進入這個入口。
    members = {}
    digest = hashlib.sha256()
    expected = first
    with open_sealed(root, source) as stream, ExitStack() as stack:
        for line in stream:
            record = json.loads(line)
            if type(record.get('seq')) is not int or record['seq'] != expected or not line.endswith(b'\n'):
                raise ValueError(f'invalid sealed sequence: {source} expected={expected}')
            key = partition(record)
            if key not in members:
                members[key] = ChannelMember(root, db, key, expected, part_bytes)
                stack.callback(members[key].close)
            members[key].add(expected, line, record.get('symbol') or '')
            expected += 1
            digest.update(line)
    if expected != last+1 or not members:
        raise ValueError(f'truncated sealed segment: {source}')
    return list(members.values()), digest.hexdigest()


def verify(root, members, first, last, expected_digest):
    # 重新開啟磁碟上的分卷，跨頻道按正式 seq 歸併後逐位元組比對輸入。
    actual = hashlib.sha256()
    count = 0
    with closing(merged_lines(root / 'archive', members)) as lines:
        for line in lines:
            actual.update(line)
            count += 1
    if count != last-first+1 or actual.hexdigest() != expected_digest:
        raise OSError(f'archive sequence or SHA-256 mismatch: {first}..{last}')


def verify_range(root, after, through):
    # 上一輪已提交但未回收的 worker 重新查證磁碟上的正式輸出後才可刪除。
    directories = [root]
    marker = root/'_state/cold.json'
    if marker.is_file():
        directories.append(volume(root,json.loads(marker.read_bytes())))
    for place in directories:
        uri = archive_db(place).as_uri()+'?mode=ro'
        with closing(sqlite3.connect(uri,uri=True)) as db:
            end = after
            for name, first, last, digest in db.execute(
                    'SELECT name,first,last,digest FROM sources WHERE last>? AND first<=? ORDER BY first',(after,through)):
                if first > end+1:
                    raise OSError(f'gap in verified output after seq {end}')
                entries = source_members(db,name)
                verify(place,entries,first,last,digest)
                end = last
            if end < through:
                raise OSError(f'missing archived output through seq {through}')


def mirror_members(root, remote, entries):
    # 只傳送新增的壓縮成員；已發布前綴永不覆寫。
    for path, start, size, *_ in entries:
        target = remote / 'archive' / path
        directory(target.parent)
        with (root/'archive'/path).open('rb') as src, target.open('r+b' if target.exists() else 'x+b') as dst:
            src.seek(start)
            if dst.seek(0, os.SEEK_END) < start:
                raise OSError(f'archive mirror missing prefix: {path}')
            dst.seek(start)
            left = size
            while left:
                block = src.read(min(1024**2, left))
                if not block:
                    raise EOFError(path)
                dst.write(block)
                left -= len(block)
            dst.truncate()
            dst.flush()
            os.fsync(dst.fileno())
        sync_directory(target.parent)


def record_source(db, source, first, last, digest, members):
    # 重試可沿用先前已成功發布到副盤的同一份收據。
    old = db.execute('SELECT first,last,digest FROM sources WHERE name=?', (source,)).fetchone()
    if old is not None:
        if old != (first,last,digest):
            raise ValueError(f'conflicting archive receipt: {source}')
        return
    with db:
        for member in members:
            member.commit(db, source)
        db.execute('INSERT INTO sources(name,first,last,digest) VALUES(?,?,?,?)', (source,first,last,digest))


def source_paths(root, source):
    # 只有 raw 直屬或日期子目錄內的完整序號檔名可讀取與回收。
    if not re.fullmatch(r'(?:[0-9]{4}-[0-9]{2}-[0-9]{2}/)?[0-9]+(?:_[A-Za-z0-9_.-]+)?\.jsonl',source):
        raise ValueError(f'invalid sealed source name: {source!r}')
    base = (root/'raw').resolve()
    paths = [base/source, base/(source+'.gz')]
    if base != root/'raw' or any(p.resolve() != p for p in paths):
        raise ValueError(f'invalid sealed source path: {source}')
    return paths


def daily_index(root, db, day, config):
    # 列出目前已確認的分卷及設定中的靜默來源；零筆不代表完整市場覆蓋。
    rows = db.execute('SELECT path,market,channel,part,bytes,rows,first,last FROM parts WHERE day=? ORDER BY path', (day,))
    files = [dict(zip(('path','market','channel','part','bytes','rows','first_seq','last_seq'), row)) for row in rows]
    totals = {m:{c:0 for c in s['channels']} for m,s in config.get('market_settings',{}).items()}
    for f in files:
        channels = totals.setdefault(f['market'], {})
        channels[f['channel']] = channels.get(f['channel'], 0) + f['rows']
    atomic_json(root/'archive'/day/'index.json', dict(layout_version=1,utc_receive_date=day,files=files,observed_rows=totals))
    sync_directory(root/'archive'/day)


def archive_source(root, databases, row, part_bytes):
    # 主副本均重新驗證成功後，才會授權來源回收。
    source, first, last = row
    db = databases[root]
    members, digest = split_source(root, db, source, first, last, part_bytes)
    entries = [member.entry() for member in members]
    verify(root, entries, first, last, digest)
    for other, remote_db in databases.items():
        if other != root:
            existing = remote_db.execute('SELECT first,last,digest FROM sources WHERE name=?',(source,)).fetchone()
            if existing:
                if existing != (first,last,digest) or sorted(source_members(remote_db,source)) != sorted(entries):
                    raise OSError(f'conflicting confirmed archive copy: {source}')
            else:
                for path, start, *_ in entries:
                    offset = remote_db.execute('SELECT bytes FROM parts WHERE path=?',(path,)).fetchone()
                    if (offset or (0,))[0] != start:
                        raise OSError(f'archive mirror position mismatch: {path}')
                mirror_members(root, other, entries)
            verify(other, entries, first, last, digest)
            record_source(remote_db, source, first, last, digest, members)
    record_source(db, source, first, last, digest, members)


def clean_sources(root, db, hot, databases, manifest, just_verified=None):
    # 提交後中斷可從收據重做；只移除該收據涵蓋的正式混合暫存檔。
    for source, first, last, digest in db.execute('SELECT name,first,last,digest FROM sources WHERE cleaned=0 ORDER BY first'):
        entries = source_members(db,source)
        for other, catalog_db in databases.items():
            if source != just_verified:
                verify(other, entries, first, last, digest)
            for day in {entry[0].split('/')[0] for entry in entries}:
                daily_index(other,catalog_db,day,manifest['config'])
        for path in source_paths(root,source):
            if path.exists():
                path.unlink()
                sync_directory(path.parent)
        if hot is not None:
            with hot:
                hot.execute('UPDATE segments SET compressed=2 WHERE name=?',(source,))
                hot.execute('UPDATE sealed_at SET moved=1 WHERE name=?',(source,))
        with db:
            db.execute('UPDATE sources SET cleaned=1 WHERE name=?',(source,))


def candidates(root, hot, manifest, cursor, limit):
    # 優先採用持久封段時間；舊唯讀備份用停止清單及完整封段的修改時間。
    if hot is not None:
        if manifest['status'] == 'stopped':
            end = hot.execute('SELECT coalesce(max(last_seq),0) FROM segments').fetchone()[0]
            if end != manifest['raw_records']:
                raise ValueError(f'sealed segment catalog ends at {end}, expected {manifest["raw_records"]}')
        yield from hot.execute('SELECT s.name,s.first_seq,s.last_seq,a.closed FROM segments s LEFT JOIN sealed_at a USING(name) '
                               'WHERE s.last_seq>? ORDER BY s.last_seq LIMIT ?', (cursor,limit)).fetchall()
    elif manifest['status'] == 'stopped':
        for name, first, last in archive_entries(root, cursor, manifest['raw_records']):
            path, zipped = source_paths(root,name)
            if not path.exists():
                path = zipped
            yield name, first, last, path.stat().st_mtime


def archive_run(root, buffer_seconds=300, limit=64, part_bytes=PART_BYTES):
    # 跨程序共用同一發布者；工作僅接受已封尾且超過緩衝時間的分段。
    if type(buffer_seconds) is not int or not 180 <= buffer_seconds <= 300:
        raise ValueError('archive buffer must be 180..300 seconds')
    root = Path(root).resolve()
    manifest = json.loads((root/'manifest.json').read_text())
    if manifest.get('schema_version') != 3:
        raise ValueError('channel archiving requires merged v3 input')
    cutoff = time.time() if manifest.get('capture_mode') == 'sealed_workers' else time.time()-buffer_seconds
    count = 0
    with publication(root), ExitStack() as stack:
        db = stack.enter_context(closing(catalog(root,manifest['run_id'])))
        databases = {root: db}
        marker = root/'_state/cold.json'
        if marker.is_file():
            remote = volume(root,json.loads(marker.read_text()))
            databases[remote] = stack.enter_context(closing(catalog(remote,manifest['run_id'])))
        elif os.environ.get('COLD_ROOT'):
            raise OSError('cold archive volume has not been bound to this run')
        path = root/'_state/merge.sqlite'
        hot = stack.enter_context(closing(sqlite3.connect(path,timeout=30))) if path.is_file() else None
        if hot and not hot.execute("SELECT 1 FROM sqlite_master WHERE name='sealed_at'").fetchone():
            hot = None
        clean_sources(root,db,hot,databases,manifest)
        cursor = db.execute('SELECT coalesce(max(last),0) FROM sources').fetchone()[0]
        previous = cursor
        for name, first, last, closed in candidates(root,hot,manifest,cursor,limit):
            if closed is None:
                raise ValueError(f'missing seal timestamp: {name}')
            if closed > cutoff or count >= limit:
                break
            if first != cursor+1 or not name.endswith('.jsonl'):
                raise ValueError(f'missing or unsealed archive input after seq={cursor}: {name}')
            source_paths(root,name)
            archive_source(root,databases,(name,first,last),part_bytes)
            clean_sources(root,db,hot,databases,manifest,name)
            count += 1
            cursor = last
        if len(databases) > 1 and (manifest['status'] != 'stopped' or cursor == manifest['raw_records']):
            if not (remote/'manifest.json').is_file() or (remote/'manifest.json').read_bytes() != (root/'manifest.json').read_bytes():
                copy_file(root/'manifest.json',remote/'manifest.json')
    if count:
        LOG.info('event=channel_archive_verified segments=%d through_seq=%d',count,cursor)
    return dict(segments=count, verified_through_seq=cursor, previous_verified_seq=previous)
