"""持續合併器的短期身分索引及按來源彙總的交付證據。"""
from contextlib import closing
import json
import sqlite3
from common.protocol import decode
from common.segments import open_sealed
from common.legacy_archive import References, continuous_segment

from common.native import WINDOW_US


class WindowIndex:
    has_seen = False

    def __init__(self, db):
        # 正式歸檔負責保存原文，工作庫只為近期事件建立身分索引。
        self.db = db
        db.executescript("""
            CREATE TABLE IF NOT EXISTS snapshot_links(feed TEXT PRIMARY KEY,request_id TEXT,update_id INTEGER,
                snapshot_seq INTEGER,matched_seq INTEGER);
            CREATE INDEX IF NOT EXISTS seen_time ON seen(received);
            CREATE TEMP VIEW all_edges AS SELECT * FROM edges;
            CREATE TEMP TABLE expired(seq INTEGER PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS source_counts(worker,feed,first_input,first_seq,received,duplicates,
                PRIMARY KEY(worker,feed)) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS marker_times(worker,feed,session,received,
                PRIMARY KEY(worker,feed,session)) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS held_edges(seq INTEGER PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS conflict_fields(variant_seq INTEGER PRIMARY KEY, fields TEXT);
            CREATE INDEX IF NOT EXISTS transport_age ON transport_log(received);
        """)

    def record(self, worker, feed, seq, delivery, duplicate):
        # 原始游標及其正式序號必須成對保存，重複事件也可形成可靠交付收據。
        row = self.counts.setdefault((worker,feed),[delivery,seq,0,0])
        row[2] += 1
        row[3] += int(duplicate)

    def commit_counts(self):
        # 同一批只對每個來源寫一次，與輸入游標及 outbox 共用提交或回滾。
        self.db.executemany('INSERT INTO source_counts VALUES(?,?,?,?,?,?) ON CONFLICT(worker,feed) DO UPDATE SET '
                            'received=received+excluded.received,duplicates=duplicates+excluded.duplicates',
                            ((*key,*row) for key,row in self.counts.items()))

    def snapshot(self, record, seq):
        # 只記錄新歸檔暖機回應，避免舊排程的進度被認成新資料。
        name = '/'.join((record['exchange'],record['symbol'],'depthSnapshot'))
        update = int(decode(record)['lastUpdateId'])
        self.db.execute('INSERT OR REPLACE INTO snapshot_links VALUES(?,?,?,?,NULL)',
                        (name,record['request_id'],update,seq))

    def confirm_links(self):
        # 用保留的深度邊核對快照附近確有接合證據，不建立 L2，也不推論整天沒有缺口。
        rows = self.db.execute('SELECT feed,update_id FROM snapshot_links WHERE matched_seq IS NULL').fetchall()
        for name,update in rows:
            market,symbol,_ = name.split('/')
            spot = market=='binance'
            depth = '/'.join((market,symbol,'depth@100ms' if spot else 'depth@0ms'))
            target = update+int(spot)
            row = self.db.execute('SELECT seq FROM edges WHERE feed=? AND u>=? AND (first<=? OR previous=?) '
                                  'ORDER BY u LIMIT 1',(depth,target,target,update)).fetchone()
            if row:
                self.db.execute('UPDATE snapshot_links SET matched_seq=? WHERE feed=?',(row[0],name))

    def prune(self, boundary, verified, limit):
        # 以所有輸入已消費的接收時間為準，分頁回收，整批歸檔未驗證前保留摘要。
        db,cutoff = self.db,int(boundary*1e6)-WINDOW_US
        removed = 0
        while True:
            with db:
                db.execute('DELETE FROM expired')
                count = db.execute('INSERT INTO expired SELECT seq FROM seen WHERE received<? AND seq<=? '
                                   'ORDER BY received LIMIT ?', (cutoff,verified,limit)).rowcount
                db.execute('INSERT OR IGNORE INTO held_edges SELECT seq FROM edges WHERE seq IN expired AND EXISTS '
                           '(SELECT 1 FROM gaps WHERE resolved=0 AND feed=edges.feed AND start_u<edges.u AND end_u>=edges.u)')
                db.execute('DELETE FROM edges WHERE seq IN expired AND seq NOT IN held_edges')
                db.execute('DELETE FROM variants WHERE seq IN expired')
                db.execute('DELETE FROM seen WHERE seq IN expired')
            removed += count
            if count < limit:
                break
        with db:
            db.execute('DELETE FROM edges WHERE seq IN held_edges AND NOT EXISTS (SELECT 1 FROM gaps WHERE '
                       'resolved=0 AND feed=edges.feed AND start_u<edges.u AND end_u>=edges.u)')
            db.execute('DELETE FROM held_edges WHERE NOT EXISTS (SELECT 1 FROM edges WHERE seq=held_edges.seq)')
            db.execute('DELETE FROM capture_segments WHERE cleaned=2')
            db.execute('DELETE FROM sealed_at WHERE name IN (SELECT name FROM segments WHERE compressed=2 AND last_seq<=?)',(verified,))
            db.execute('DELETE FROM segments WHERE compressed=2 AND last_seq<=?',(verified,))
            db.execute('DELETE FROM transport_log WHERE received<?',(cutoff,))
            db.execute('DELETE FROM markers WHERE (worker,feed,session) IN '
                       '(SELECT worker,feed,session FROM marker_times WHERE received<?)',(cutoff,))
            db.execute('DELETE FROM marker_times WHERE received<?',(cutoff,))
        return dict(removed=removed,active_keys=db.execute('SELECT count(*) FROM seen').fetchone()[0],
                    reusable_pages=db.execute('PRAGMA freelist_count').fetchone()[0],consumed_through_us=int(boundary*1e6))


def original(store, seq):
    # 只在真正的內容衝突時讀回第一份，涵蓋未寫 outbox、目前開檔及已歸檔成員。
    db = store.db
    pending = db.execute('SELECT payload FROM outbox WHERE seq=?',(seq,)).fetchone()
    if pending:
        return json.loads(pending[0])
    name = db.execute('SELECT name FROM segments WHERE first_seq<=? AND last_seq>=?',(seq,seq)).fetchone()
    if not name and (store.root/'archive/catalog.sqlite').exists():
        with closing(sqlite3.connect((store.root/'archive/catalog.sqlite').as_uri()+'?mode=ro',uri=True)) as archive:
            name = archive.execute('SELECT name,first,last,digest FROM sources WHERE first<=? AND last>=?',(seq,seq)).fetchone()
    if name and len(name)>1 and store.continuous:
        manifest = json.loads((store.root/'manifest.json').read_bytes())
        stream = continuous_segment(store.root,manifest,name[0],name[1:])
    elif name:
        stream = open_sealed(store.root,name[0])
    else:
        path = db.execute('SELECT path FROM output').fetchone()[0]
        if not path:
            raise OSError(f'original content missing at seq {seq}')
        stream = (store.root/path).open('rb')
    with stream as rows:
        for line in rows:
            row = line if isinstance(line,dict) else json.loads(line)
            if row['seq']==seq:
                return row
    raise OSError(f'original content missing at seq {seq}')


def differences(a,b,path=''):
    # 逐層列出變動或遺失的原生欄位，陣列差異歸於該欄位。
    if isinstance(a,dict) and isinstance(b,dict):
        for key in sorted(a.keys() | b.keys()):
            name = f'{path}.{key}' if path else key
            if key not in a or key not in b:
                yield name
            else:
                yield from differences(a[key],b[key],name)
    elif a!=b or type(a) is not type(b):
        yield path


def changed_fields(store, previous, record):
    # 原文保留在正常落盤路徑，無需為全部正常成交另外保存一份欄位明細。
    row = original(store,previous)
    if 'archive_ref' in row and 'raw' not in row:
        manifest = json.loads((store.root/'manifest.json').read_bytes())
        with closing(References(store.root,manifest['predecessor'])) as refs:
            row = refs.resolve(row)
    return list(differences(decode(row),decode(record)))
