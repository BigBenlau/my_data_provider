"""固定 A/B 批次結案後驗證可攜歸檔，回收僅供該批採集使用的資料庫。"""
from contextlib import closing
import gzip
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import time

from common.channel_archive import archive_db, read_catalog, source_members
from ...runtime.state import exclusive, publish, read
from .channels import publication, verify
from .retention import sync_directory

DATABASES = ('_state/merge.sqlite', '_state/index_archive.sqlite', '_state/schedule.sqlite',
             '_spool/A/spool.sqlite', '_spool/B/spool.sqlite')


def connect(path, mode='ro'):
    # 禁止 SQLite 在路徑不存在時建立一個空工作庫。
    return closing(sqlite3.connect(path.as_uri() + '?mode=' + mode, uri=True, timeout=1))


def closed_manifest(root):
    # 結案筆數必須來自兩席排空後的正式 manifest 及成功的最後一輪報告。
    m = read(root/'manifest.json')
    if (m.get('capture_mode') != 'sealed_workers' or m.get('schema_version') != 3
            or m.get('archive_layout_version') not in (1, 2) or m.get('status') != 'stopped'
            or not m.get('run_id') or type(m.get('raw_records')) is not int or m['raw_records'] < 0):
        raise ValueError(f'expected a finalized fixed-worker batch: {root}')
    report = read(root/'_state/archive-health.json')
    if report.get('ok') is not True or report.get('verified_through_seq') != m['raw_records']:
        raise ValueError('archive completion report does not cover the finalized run')
    return m


def drained(root, db, manifest):
    # 游標、兩個 spool、工作段及正式輸出均需排空。保留任何身份或狀態不明的現場。
    total = manifest['raw_records']
    if (db.execute('SELECT seq,written,path FROM output').fetchall() != [(total,total,None)]
            or db.execute('SELECT 1 FROM outbox LIMIT 1').fetchone()):
        raise ValueError('uncommitted output or worker receipts')
    cursors = dict(db.execute('SELECT worker,cursor FROM inputs'))
    ends = dict(A=0,B=0)
    rows = db.execute('SELECT worker,first,last,start_output,required_output,cleaned FROM capture_segments ORDER BY worker,first')
    for slot,first,last,start,end,cleaned in rows:
        if (slot not in ends or first!=ends[slot]+1 or last<first or cleaned!=2 or start is None or end is None
                or not 0<=start<=end<=total):
            raise ValueError(f'{slot}: missing or uncommitted worker receipt')
        ends[slot] = last
    for slot in ('A','B'):
        folder = root/'workers'/slot
        mark = read(folder/'sealed.json')
        last = mark.get('last')
        if (mark.get('worker') != slot or mark.get('run_id') != manifest['run_id'] or mark.get('stopped') is not True
                or type(last) is not int or last!=ends[slot] or cursors.get(slot,0) != last):
            raise ValueError(f'{slot}: stopped watermark does not match committed cursor')
        if any(folder.glob('*.jsonl*')) or any(folder.glob('*.ready')) or (folder/'pending.json').exists():
            raise ValueError(f'{slot}: worker input still present')
        spool = root/'_spool'/slot/'spool.sqlite'
        with connect(spool) as source:
            if (source.execute('SELECT seq,ack FROM state').fetchall() != [(last,last)]
                    or source.execute('SELECT 1 FROM items LIMIT 1').fetchone()):
                raise ValueError(f'{slot}: spool not fully acknowledged')
    if any((root/'raw').rglob('*.jsonl*')):
        raise ValueError('merged raw files still await archive cleanup')


def archive_proof(root, manifest, state=None):
    # 核對 run_id、序號覆蓋及每個壓縮成員與整段原文的摘要，完整讀過才可釋放工作庫。
    digest = hashlib.sha256()
    end = 0
    if state is not None:
        expected = state.execute('SELECT name,first_seq,last_seq,compressed FROM segments ORDER BY first_seq')
    with read_catalog(archive_db(root), manifest['run_id']) as db:
        for name, first, last, checksum, cleaned in db.execute('SELECT name,first,last,digest,cleaned FROM sources ORDER BY first'):
            if cleaned != 1 or first != end+1 or last < first or last > manifest['raw_records']:
                raise ValueError(f'incomplete archive at {name}')
            if state is not None and next(expected,None) != (name,first,last,2):
                raise ValueError(f'archive differs from merge catalog: {name}')
            verify(root, source_members(db,name), first, last, checksum)
            digest.update(json.dumps([name,first,last,checksum]).encode() + b'\n')
            end = last
    if end != manifest['raw_records'] or state is not None and next(expected,None) is not None:
        raise ValueError('archive does not cover all finalized output')
    return digest.hexdigest()


def save_incidents(root, db):
    # 保留每段缺口及衝突兩側的正式 seq，串流寫出避免將歷史事件一次放進記憶體。
    target = root/'_state/incidents.jsonl.gz'
    tmp = target.with_suffix('.tmp')
    counts = {}
    digest = hashlib.sha256()
    with tmp.open('wb') as raw:
        with gzip.GzipFile(fileobj=raw,mode='wb',mtime=0) as stream:
            for table in ('gaps','conflicts'):
                cursor = db.execute(f'SELECT * FROM {table} ORDER BY rowid')
                names = [column[0] for column in cursor.description]
                counts[table] = 0
                for row in cursor:
                    line = json.dumps(dict(table=table, **dict(zip(names,row))), separators=(',',':')).encode()+b'\n'
                    stream.write(line)
                    digest.update(line)
                    counts[table] += 1
        raw.flush()
        os.fsync(raw.fileno())
    with gzip.open(tmp,'rb') as stream:
        if stream_hash(stream) != digest.hexdigest():
            raise OSError('incident export verification failed')
    os.replace(tmp,target)
    sync_directory(target.parent)
    return dict(counts=counts, sha256=digest.hexdigest())


def stream_hash(stream):
    # 不依賴 Python 3.11 的 file_digest，server 上亦可分塊查證。
    digest = hashlib.sha256()
    for block in iter(lambda: stream.read(1024*1024), b''):
        digest.update(block)
    return digest.hexdigest()


def file_id(path):
    # 固定實體檔案身分，中斷後不可刪除被換入的另一個工作庫。
    st = path.stat()
    return [st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns]


def has_sidecar(path):
    # 出現孤立 WAL 或未完成的 journal 必須保留給 SQLite 恢復。
    return any(Path(str(path)+suffix).exists() for suffix in ('-wal','-shm','-journal'))


def checkpoint_files(root, names=DATABASES):
    # 已結案且全程持有寫入者的排他鎖，請 SQLite 自行清理 WAL。讀者佔用時留待下輪。
    files = {}
    for name in names:
        path = root/name
        if path.exists():
            with connect(path,'rw') as db:
                if db.execute('PRAGMA journal_mode=DELETE').fetchone() != ('delete',):
                    raise OSError(f'database still in use: {path}')
            files[name] = file_id(path)
        if has_sidecar(path):
            raise OSError(f'database has active sidecars: {path}')
    return files


def reclaim(root):
    # 此入口可讀兩代可攜歸檔。先完成全套核對，再原子發布許可，最後逐一回收。
    root = Path(root).resolve()
    databases = [n for n in DATABASES if not (n=='_state/schedule.sqlite' and (root/'_state/schedule-owner.json').exists())]
    names = (*databases, 'manifest.json','archive/catalog.sqlite','_state/reclaim.json','_state/incidents.jsonl.gz',
             '_state/reclaim.json.tmp','_state/incidents.jsonl.tmp','.collector.lock','archive/.writer.lock','workers/A','workers/B','raw')
    if any((root/n).resolve() != root/n for n in names) or (root/'_state/cold.json').exists():
        raise ValueError(f'expected local files in one run directory: {root}')
    closed_manifest(root)
    with exclusive(root/'.collector.lock'), publication(root):
        m = closed_manifest(root)
        path = root/'_state/reclaim.json'
        receipt = read(path)
        if receipt:
            if receipt.get('run_id') != m['run_id'] or receipt.get('raw_records') != m['raw_records']:
                raise ValueError('cleanup receipt belongs to a different run')
            if receipt['status'] == 'complete':
                if any((root/n).exists() or has_sidecar(root/n) for n in databases):
                    raise ValueError('work databases reappeared after cleanup')
                return receipt
            if receipt['status'] != 'verified' or archive_proof(root,m) != receipt['archive_sha256']:
                raise ValueError('archive differs from the cleanup receipt')
            with gzip.open(root/'_state/incidents.jsonl.gz','rb') as stream:
                if stream_hash(stream) != receipt['incidents']['sha256']:
                    raise ValueError('incident report differs from the cleanup receipt')
        else:
            with connect(root/'_state/merge.sqlite') as db:
                drained(root,db,m)
                archive_sha = archive_proof(root,m,db)
                incidents = save_incidents(root,db)
            receipt = dict(status='verified',run_id=m['run_id'],raw_records=m['raw_records'],archive_sha256=archive_sha,
                           incidents=incidents, files=checkpoint_files(root,databases), verified_us=time.time_ns()//1000)
            publish(path,receipt)
        # 已移交的排程庫由新席位持續寫入，只檢查本次要回收的工作庫及其附屬檔。
        remaining = [root/n for n in databases if (root/n).exists()]
        if any(has_sidecar(root/n) for n in databases) or any(file_id(p)!=receipt['files'].get(str(p.relative_to(root))) for p in remaining):
            raise ValueError('work database changed after verification')
        for target in remaining:
            target.unlink()
            sync_directory(target.parent)
        receipt.update(status='complete', removed_bytes=sum(v[2] for v in receipt['files'].values()))
        publish(path,receipt)
        return receipt
