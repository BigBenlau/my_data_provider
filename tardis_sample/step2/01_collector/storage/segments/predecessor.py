"""首次從既有固定 A/B 升級，前綴只複製收據，後續已驗證原文作為有序輸入。"""
from contextlib import closing
import json
import time
from common.channel_archive import archive_db, read_catalog
from common.legacy_archive import predecessor, verified
from ...runtime.network.transport import key
from ...runtime.redundancy import stable_json
from ...runtime.state import exclusive, publish, read
from ..archive.channels import catalog
from ..window import WINDOW_US


def register(root, old):
    # 新 worker 啟動前凍結歷史前綴，同步登記舊排程的所有權。重試不移動前綴。
    with exclusive(root/'_state/merge.lock',wait=True):
        m = read(root/'manifest.json')
        prior = read(old/'manifest.json')
        family = m['config']['family']
        path = old.resolve().relative_to(root.resolve().parents[1]).as_posix()
        info = dict(run_id=prior['run_id'],path=path,family=family)
        if m.get('predecessor'):
            if any(m['predecessor'][k]!=v for k,v in info.items()):
                raise ValueError('predecessor changed during registration')
            return
        if prior['config']['family']!=family or (root/'_state/merge.sqlite').exists():
            raise ValueError('predecessor must be registered before starting the continuous merger')
        if not (old/'_state/schedule.sqlite').is_file():
            raise FileNotFoundError(old/'_state/schedule.sqlite')
        end = 0
        with read_catalog(archive_db(old),prior['run_id']) as source, closing(catalog(root,m['run_id'])) as target, target:
            copied, = target.execute('SELECT coalesce(max(last),0) FROM sources').fetchone()
            for row in source.execute('SELECT name,first,last,digest FROM sources WHERE cleaned=1 ORDER BY first'):
                if row[1]!=end+1 or row[2]<row[1] or len(row[3])!=64:
                    raise ValueError(f'{old}: invalid source receipt at {row[0]}')
                current = target.execute('SELECT name,first,last,digest FROM sources WHERE first=?',(row[1],)).fetchone()
                if current is None:
                    target.execute('INSERT INTO sources VALUES(?,?,?,?,1)',row)
                elif current!=row:
                    raise ValueError(f'{root}: conflicting predecessor receipt')
                end = row[2]
            if copied>end:
                raise ValueError(f'{root}: predecessor receipt history moved backwards')
        publish(old/'_state/schedule-owner.json',dict(archive_id=m['run_id']))
        publish(root/'_state/quota.json',dict(path=path+'/_state'))
        info.update(prefix=end,registered_us=time.time_ns()//1000)
        publish(root/'manifest.json',dict(m,predecessor=info,started_us=prior['started_us']))


def event_key(store, row):
    # 舊版已拆批，每筆僅取可證明身分的鍵。未知原文在正式消費時仍會保留。
    try:
        events = store.decoder.events(row)
    except (ValueError,KeyError,TypeError):
        return None
    if len(events)==1 and events[0]['strong']:
        event = events[0]
        return store.feed_key(key(row)),store.packed_key(event['ident']),store.packed_key(event['digest'])


def bootstrap(store, info):
    # 沿用已驗證的正式前綴，僅重建交接前仍可能重複的近期摘要。
    db = store.db
    db.executescript("""
        CREATE TABLE IF NOT EXISTS predecessor(last INTEGER,boundary REAL);
        CREATE TABLE IF NOT EXISTS prior_rows(seq INTEGER PRIMARY KEY,feed,ident,digest,received,payload);
        CREATE INDEX IF NOT EXISTS prior_match ON prior_rows(feed,ident,digest,received);
    """)
    if db.execute('SELECT 1 FROM predecessor').fetchone():
        return
    limit = info['registered_us']-WINDOW_US
    with db, read_catalog(archive_db(store.root),read(store.root/'manifest.json')['run_id']) as source:
        end = info['prefix']
        if db.execute('SELECT seq,written FROM output').fetchone()!=(0,0):
            raise ValueError('cannot overwrite an active archive')
        db.execute('INSERT INTO predecessor VALUES(?,0)',(end,))
        db.execute('INSERT INTO inputs VALUES(?,?)',('legacy',end))
        db.execute('UPDATE output SET seq=?,written=?',(end,end))
        query = 'SELECT name,first,last,digest FROM sources WHERE last<=? ORDER BY last DESC'
        for name,*receipt in source.execute(query,(end,)):
            recent = True
            with verified(store.root,info,name,receipt) as lines:
                for line in lines:
                    row = json.loads(line)
                    if row['local_timestamp']<limit:
                        recent = False
                    elif (identity:=event_key(store,row)):
                        db.execute('INSERT INTO seen VALUES(?,?,?,?,1,?)',(row['seq'],*identity,row['local_timestamp']))
            if not recent:
                break


def import_segment(store, info, source, boundary):
    # 同一交易只加入驗證完畢的一段，舊側先建立比對索引，即使新線先收到也能引用舊原文。
    name,*receipt = source
    db = store.db
    with verified(store.root,info,name,receipt) as lines, db:
        for line in lines:
            row = json.loads(line)
            row.update(archive_ref=[*source,row['seq']],source_run_id=info['run_id'],
                       session=row.get('source_session',row.get('session')),delivery_sequence=row['seq'])
            received = row['local_timestamp']
            identity = event_key(store,row) or (None,None,None)
            db.execute('INSERT INTO prior_rows VALUES(?,?,?,?,?,?)',(row['seq'],*identity,received,stable_json(row)))
            boundary = max(boundary,received/1e6)
        db.execute('UPDATE predecessor SET last=?,boundary=?',(receipt[1],boundary))
    return receipt[1],boundary


def prepare(store, manifest, marks):
    # 只讀到舊合併器已確認的收據，不推測尚未封尾的舊席位已經沒有行情。
    info = manifest['predecessor']
    proof = read(store.root/'_state/predecessor-complete.json')
    if proof:
        if proof['run_id']!=info['run_id']:
            raise ValueError('predecessor completion receipt mismatch')
        return
    old,m = predecessor(store.root,info)
    bootstrap(store,info)
    store.importing = True
    db = store.db
    last,boundary = db.execute('SELECT last,boundary FROM predecessor').fetchone()
    if last==store.cursor('legacy'):
        with read_catalog(archive_db(old),info['run_id']) as source:
            query = 'SELECT name,first,last,digest FROM sources WHERE cleaned=1 AND last>? ORDER BY first LIMIT 4'
            pending = source.execute(query,(last,)).fetchall()
        for row in pending:
            if row[1]!=last+1:
                raise ValueError(f'{old}: missing predecessor data after {last}')
            last,boundary = import_segment(store,info,row,boundary)
    store.legacy_backlog = last>0 and bool(source_more(old,info,last))
    done = m['status']=='stopped' and last==m.get('raw_records')
    marks['legacy'] = dict(run_id=info['run_id'],worker='legacy',last=last,boundary=boundary,stopped=done,retiring=done)


def source_more(old, info, last):
    # 只讀取下一份已驗證收據，避免等待新段時反覆解壓整批歷史。
    with read_catalog(archive_db(old),info['run_id']) as source:
        return source.execute('SELECT 1 FROM sources WHERE cleaned=1 AND last>? LIMIT 1',(last,)).fetchone()


def legacy_stream(store, mark, batch):
    # 舊存檔已經通過原合併器的緩衝，按舊 seq 逐一送入同一交錯排序。
    from .merge import advance
    db = store.db
    cursor = store.cursor('legacy')
    order = db.execute("SELECT coalesce(max(boundary),0) FROM capture_frontiers WHERE worker='legacy'").fetchone()[0]
    stamp = int(order*1e6)
    while cursor<mark['last']:
        row = db.execute('SELECT payload FROM prior_rows WHERE seq=?',(cursor+1,)).fetchone()
        if not row:
            raise OSError(f'predecessor missing at {cursor+1}')
        record = json.loads(row[0])
        stamp = max(stamp,record['local_timestamp'])
        yield stamp,record,len(row[0].encode())
        cursor += 1
    batch.flush()
    advance(store,'legacy',mark['boundary'])
    yield float('inf') if mark['stopped'] else int(mark['boundary']*1e6),None,0


def matching_original(store, identity, record):
    # 新側先到時優先引用已存在的原文。只有可靠 ID 及相同版本才可取代新副本。
    stamp = record['local_timestamp']
    row = store.db.execute('SELECT payload FROM prior_rows WHERE feed=? AND ident=? AND digest=? '
                           'AND received BETWEEN ? AND ? ORDER BY seq LIMIT 1',(*identity,stamp-WINDOW_US,stamp+WINDOW_US)).fetchone()
    if not row:
        return record
    prior = json.loads(row[0])
    if prior['local_timestamp']<=stamp:
        return prior
    linked = dict(record,archive_ref=prior['archive_ref'])
    if record['raw']!=prior['raw']:
        linked['raw_patch'] = raw_patch(prior['raw'],record['raw'])
    return linked


def raw_patch(old, first):
    # 新線先抵達且 E 或序列化不同時，只保存異動區段，還原最早的完整原文。
    begin = 0
    while begin<min(len(old),len(first)) and old[begin]==first[begin]:
        begin += 1
    end = 0
    while end<min(len(old),len(first))-begin and old[-end-1]==first[-end-1]:
        end += 1
    return [begin,len(old)-end,first[begin:len(first)-end]]


def checkpoint(store, mark, verified_seq):
    # 正式歸檔驗證完成後才回收暫存引用，最終收據授權舊工作庫結案。
    cursor = store.cursor('legacy')
    with store.db:
        store.db.execute('DELETE FROM prior_rows WHERE seq<=?',(cursor,))
    if mark['stopped'] and cursor==mark['last']:
        publish(store.root/'_state/predecessor-complete.json',dict(run_id=mark['run_id'],last=cursor,seq=verified_seq))
