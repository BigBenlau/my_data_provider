"""依收據讀取每日混合或逐頻道 gzip，還原每個原始封段。"""
from contextlib import closing, contextmanager, ExitStack
import gzip
import hashlib
import heapq
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryFile
import zlib


class MemberRange:
    def __init__(self, handle, start, size):
        # gzip 只看見已提交的成員，後續追加或崩潰留下的尾端不影響讀者。
        if start < 0 or size <= 0:
            raise ValueError('invalid gzip member range')
        handle.seek(start)
        self.handle = handle
        self.remaining = size

    def read(self, size=-1):
        # 限制壓縮串流讀取範圍，提早遇到實體檔尾視為損壞。
        size = self.remaining if size < 0 else min(size, self.remaining)
        data = self.handle.read(size)
        if size and not data:
            raise EOFError('truncated channel archive member')
        self.remaining -= len(data)
        return data


def archive_db(root):
    # 歸檔目錄可與 manifest 一起獨立搬移，不需要採集程序的工作資料庫。
    return Path(root) / 'archive' / 'catalog.sqlite'


class ArchiveIdentityError(ValueError):
    """歸檔身分無法與指定的採集批次對應。"""


@contextmanager
def read_catalog(path, run_id):
    # 身分與成員收據必須取自同一唯讀快照，避免搬移或替換目錄後讀到其他批次。
    with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro', uri=True)) as db:
        db.execute('BEGIN')
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='identity'").fetchone():
            raise ArchiveIdentityError(f'channel archive has no run identity: {path}')
        actual = db.execute('SELECT run FROM identity LIMIT 2').fetchall()
        if not run_id or actual != [(run_id,)]:
            raise ArchiveIdentityError(f'channel archive run_id mismatch: {path} expected={run_id!r} found={actual!r}')
        yield db


def mirror_root(root):
    # 冷盤必須符合這個 run 已發布的裝置與目錄綁定。
    from .segments import volume
    marker = root/'_state/cold.json'
    if marker.is_file():
        try:
            return volume(root,json.loads(marker.read_bytes()))
        except (ValueError,KeyError,TypeError) as exc:
            raise OSError(f'invalid cold volume binding: {marker}') from exc


def replay_catalog(root, run_id):
    # 優先驗熱目錄；熱目錄遺失或不可讀時，冷目錄可獨立提供完整封段名稱。
    path = archive_db(root)
    if path.is_file():
        try:
            with read_catalog(path,run_id) as db:
                db.execute('SELECT name,first,last FROM sources LIMIT 1').fetchone()
            return path
        except sqlite3.DatabaseError:
            pass
    try:
        remote = mirror_root(root)
        if remote and archive_db(remote).is_file():
            alternate = archive_db(remote)
            with read_catalog(alternate,run_id) as db:
                db.execute('SELECT name,first,last FROM sources LIMIT 1').fetchone()
            return alternate
    except (OSError,sqlite3.DatabaseError):
        return None


def archive_sources(root, last=None):
    # 每列對應一個已完整驗證的邏輯分段，序號仍跨市場連續。
    path = archive_db(root)
    if path.is_file():
        with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro', uri=True)) as db:
            yield from db.execute('SELECT name,first,last FROM sources WHERE last<=? ORDER BY first',
                                  (last if last is not None else 2**63-1,))


def compressed_digest(file, start, size):
    # 對已發布的壓縮範圍分塊計算摘要，不會讀進下一個成員。
    window = MemberRange(file,start,size)
    digest = hashlib.sha256()
    while window.remaining:
        digest.update(window.read(1024**2))
    return digest.hexdigest()


def source_members(db, name):
    # 取回原文摘要及壓縮摘要，後者讓 02 在產生任何一列前發現成員受損。
    return db.execute('SELECT path,start,size,rows,digest,compressed_digest FROM members WHERE source=? '
                      'ORDER BY path,start',(name,)).fetchall()


def member_lines(directory, member, precheck=False, *, decoded=False):
    # 逐行驗證欄位、序號及原文摘要，單一成員內允許跨頻道序號間隙。
    path, start, size, count, digest, compressed = member
    base = directory.resolve()
    filename = (directory / path).resolve()
    if not filename.is_relative_to(base):
        raise ValueError('invalid channel archive path')
    actual = hashlib.sha256()
    seen = previous = 0
    with filename.open('rb') as raw:
        if precheck and compressed_digest(raw,start,size) != compressed:
            raise OSError(f'compressed member SHA-256 mismatch: {path}')
        window = MemberRange(raw, start, size)
        with gzip.GzipFile(fileobj=window, mode='rb') as stream:
            for line in stream:
                record = json.loads(line)
                seq = record['seq']
                if type(seq) is not int or seq <= previous or not line.endswith(b'\n'):
                    raise ValueError(f'invalid sequence or truncated line in {path}')
                seen += 1
                previous = seq
                actual.update(line)
                yield seq, record if decoded else line
    if seen != count or actual.hexdigest() != digest:
        raise OSError(f'channel archive count/SHA-256 mismatch: {path}')


def verified_member(directory, member, *, decoded=False):
    # 冷盤恢復只有在整個成員通過壓縮及原文摘要後才可交付第一列。
    with TemporaryFile() as verified:
        for _,line in member_lines(directory,member,precheck=True):
            verified.write(line)
        verified.seek(0)
        for line in verified:
            record = json.loads(line)
            yield record['seq'], record if decoded else line


def merged_lines(directory, members, warn=None, fallback=None, recovered=None, verify_first=False, extra_receipts=None, *, check_compressed=False, decoded=False):
    # 一次只打開同一原始封段用到的來源，各頻道目前一行參與歸併。
    def readable(member):
        # 任一頻道損壞時，02 仍可處理其他頻道並由原始序號定位缺失。
        errors = (OSError,EOFError,ValueError,KeyError,sqlite3.Error,zlib.error)
        last = 0
        try:
            receipt_path = (extra_receipts or {}).get(member)
            if verify_first or receipt_path:
                source = verified_member(directory, member, decoded=decoded)
            else:
                source = member_lines(directory, member, precheck=warn is not None or check_compressed, decoded=decoded)
            for seq,line in source:
                last = seq
                yield seq,line
            if receipt_path and recovered:
                recovered(member[0],str(receipt_path))
            return
        except errors as exc:
            detail = str(exc)
        if fallback:
            try:
                other = fallback(member)
                if other is not None:
                    for seq,line in verified_member(other,member,decoded=decoded):
                        if seq>last:
                            yield seq,line
                    if recovered:
                        recovered(member[0],str(other/member[0]))
                    return
            except errors as exc:
                detail += f'; cold mirror: {exc}'
        if warn is None:
            raise OSError(f'unreadable channel member {member[0]}: {detail}')
        warn(member[0],detail)
    with ExitStack() as stack:
        streams = [stack.enter_context(closing(readable(m))) for m in members]
        for _, line in heapq.merge(*streams, key=lambda item: item[0]):
            yield line


def missing_scopes(root, source, part, catalog_path=None, run_id=None):
    # 只有成員筆數完整涵蓋原封段才可歸屬缺口；舊目錄缺商品明細時退至市場與頻道。
    path = catalog_path or archive_db(root)
    run_id = run_id or json.loads((Path(root)/'manifest.json').read_bytes()).get('run_id')
    with read_catalog(path,run_id) as db:
        span = db.execute('SELECT first,last FROM sources WHERE name=?',(source,)).fetchone()
        count = db.execute('SELECT sum(rows) FROM members WHERE source=?',(source,)).fetchone()[0]
        if not span or count != span[1]-span[0]+1:
            return []
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='member_feeds'").fetchone():
            # 每日混合檔的一個成員可能包含多個市場、頻道與商品。
            rows = db.execute('SELECT f.market,f.channel,f.symbol,f.first,f.last FROM member_feeds f '
                              'JOIN members m USING(path,start) WHERE m.source=? AND m.path=?', (source,part))
            return [dict(exchange=m,channel=c,symbol=s,first_seq=a,last_seq=b) for m,c,s,a,b in rows]
        partition = db.execute('SELECT market,channel FROM parts WHERE path=?',(part,)).fetchone()
        if not partition:
            return []
        symbols = []
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='member_symbols'").fetchone():
            symbols = list(db.execute('SELECT s.symbol,s.first,s.last FROM member_symbols s JOIN members m '
                                      'USING(path,start) WHERE m.source=? AND m.path=?',(source,part)))
        return [dict(exchange=partition[0], channel=partition[1], symbol=symbol,
                     first_seq=first, last_seq=last) for symbol,first,last in symbols or [(None,*span)]]


def catalog_members(path, run_id, name, receipt):
    # 行情成員與上層固定的首末序號、原文 SHA 取自同一個已識別目錄。
    with read_catalog(path,run_id) as db:
        current = db.execute('SELECT first,last,digest FROM sources WHERE name=?',(name,)).fetchone()
        if current is None and receipt:
            return []
        if receipt and current != receipt:
            raise OSError(f'channel archive source receipt mismatch: {name}')
        return source_members(db,name)


def cold_archive(root, name, member=None, run_id=None, receipt=None):
    # 已知熱收據時要求來源、成員範圍及兩份摘要完全一致。
    remote = mirror_root(root)
    if remote is None:
        return None
    path = archive_db(remote)
    try:
        members = catalog_members(path,run_id,name,receipt)
    except sqlite3.DatabaseError:
        if not member or not receipt:
            raise
        if json.loads((remote/'manifest.json').read_bytes()).get('run_id') != run_id:
            raise ArchiveIdentityError(f'cold manifest run_id mismatch: {remote}')
        # 缺失冷目錄時仍有熱盤的完整成員收據，先核身再按位元組驗證。
        return path.parent,[member]
    if not members or member is not None and member not in members:
        raise OSError(f'cold channel archive receipt mismatch: {name}')
    return path.parent,members


def supplement_members(root, name, run_id, receipt, members):
    # 部分熱成員收據遺失時，已驗同一來源 SHA 的冷清單可補回空缺；任一已知位址衝突則捨棄副本。
    try:
        alternate = cold_archive(root,name,run_id=run_id,receipt=receipt)
        if not alternate:
            return members,{}
        directory,others = alternate
        existing = {m[:2]:m for m in members}
        if any(m[:2] in existing and m!=existing[m[:2]] for m in others):
            return members,{}
        added = {m:directory/'catalog.sqlite' for m in others if m[:2] not in existing}
        combined = members+list(added)
        if sum(m[3] for m in combined)<=receipt[1]-receipt[0]+1:
            return combined,added
    except (OSError,sqlite3.Error,ValueError):
        pass
    return members,{}


def archived_segment(root, name, warn=None, recovered=None, run_id=None, receipt=None, *, decoded=False):
    # 目錄與實體分卷分開驗證，熱盤可以用同一 run 的冷盤收據還原。
    root = Path(root)
    path = archive_db(root)
    if run_id is None and (path.is_file() or (root/'_state/cold.json').is_file()):
        run_id = json.loads((root/'manifest.json').read_bytes()).get('run_id')
    members = []
    if path.is_file():
        try:
            members = catalog_members(path,run_id,name,receipt)
        except (OSError,sqlite3.Error):
            if not recovered or not (root/'_state/cold.json').is_file():
                raise
    extra = {}
    cold_receipt = not members
    if cold_receipt:
        alternate = cold_archive(root,name,run_id=run_id,receipt=receipt) if recovered else None
        if not alternate:
            raise FileNotFoundError(name)
        _,members = alternate
    elif receipt and recovered and sum(m[3] for m in members)<receipt[1]-receipt[0]+1:
        members,extra = supplement_members(root,name,run_id,receipt,members)
    def fallback(member):
        # 先用已驗收據核對可用熱分卷，再檢查已綁定的冷盤成員。
        alternate = cold_archive(root,name,member,run_id,receipt)
        return alternate[0] if alternate else None
    return closing(merged_lines(path.parent,members,warn,fallback if recovered else None,recovered,
                                cold_receipt or bool(warn and not receipt),extra,decoded=decoded))
