"""交付表、持久游標、磁碟配額與連線設定。"""
from pathlib import Path
import shutil
import sqlite3
from .raw import StorageError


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
