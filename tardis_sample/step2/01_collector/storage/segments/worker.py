"""每個 worker 的不可變原文分段；完成標記晚於原文同步及讀回校驗。"""
from contextlib import closing
import hashlib
import json
import os
import sqlite3
import time

from ...runtime.state import publish
from ..archive.retention import sync_directory


def input_rows(path, info, sized=False):
    # 校驗封段整個輸入序列，連控制事件也必須有對應本地序號。
    digest = hashlib.sha256()
    seq = info['first']
    with path.open('rb') as source:
        for line in source:
            record = json.loads(line)
            if not line.endswith(b'\n') or record.get('delivery_sequence') != seq:
                raise ValueError(f'worker sequence mismatch: {path} expected={seq}')
            digest.update(line)
            yield (record, len(line)) if sized else record
            seq += 1
    if seq-1 != info['last'] or digest.hexdigest() != info['sha256']:
        raise ValueError(f'worker segment count/SHA-256 mismatch: {path}')


def verify_input(path, info):
    # 先完整驗證，再允許合併或轉移 SQLite 暫存的所有權。
    for _ in input_rows(path, info):
        pass


def complete_seal(spool, folder, cohort_id=None, run_id=None):
    # 遇到前次封段中斷時重新驗證，再發布合併器可見的完成標記。
    pending = folder / 'pending.json'
    if not pending.exists():
        return
    info = json.loads(pending.read_text())
    if info.get('cohort_id',run_id if cohort_id else None)!=cohort_id:
        raise ValueError('pending segment cohort mismatch')
    path = folder / f"{info['first']:020d}.jsonl"
    verify_input(path, info)
    if spool.ack < info['last']:
        if spool.ack != info['first']-1:
            raise ValueError('worker seal starts after unacknowledged rows')
        spool.acknowledge(info['last'])
    os.replace(pending, path.with_suffix('.ready'))
    sync_directory(folder)


def seal_worker(spool, folder, slot, target, boundary, stopped=False, *, run_id=None, cohort_id=None, capture_end_us_exclusive=None):
    # 只讀已提交的 SQLite 列；完整原文與摘要發布後才回收原佇列列。
    complete_seal(spool, folder, cohort_id, run_id)
    first = spool.ack + 1
    if first <= target:
        path = folder / f'{first:020d}.jsonl'
        digest = hashlib.sha256()
        tmp = path.with_suffix('.jsonl.part')
        uri = (spool.root / 'spool.sqlite').resolve().as_uri()+'?mode=ro'
        with closing(sqlite3.connect(uri,uri=True)) as db, tmp.open('wb') as dest:
            for payload, in db.execute('SELECT CAST(payload AS BLOB) FROM items WHERE seq BETWEEN ? AND ? ORDER BY seq',(first,target)):
                line = payload + b'\n'
                dest.write(line)
                digest.update(line)
            dest.flush()
            os.fsync(dest.fileno())
        os.replace(tmp,path)
        sync_directory(folder)
        publish(folder/'pending.json',dict(worker=slot,first=first,last=target,sha256=digest.hexdigest(),
                                           boundary=boundary,closed=time.time(),**({'cohort_id':cohort_id} if cohort_id else {})))
        complete_seal(spool,folder,cohort_id,run_id)
    mark = dict(worker=slot,last=target,boundary=boundary,stopped=stopped)
    if run_id is not None:
        mark['run_id'] = run_id
    if cohort_id:
        mark['cohort_id'] = cohort_id
    if stopped and capture_end_us_exclusive is not None:
        mark['capture_end_us_exclusive'] = capture_end_us_exclusive
    publish(folder/'sealed.json',mark)


def resume_watermark(spool, folder, slot, run_id=None, cohort_id=None):
    # 恢復已確認但尚未公布的尾段；遺失 spool 時絕不能從一重新覆寫舊段。
    marker = folder/'sealed.json'
    saved = json.loads(marker.read_bytes()) if marker.is_file() else dict(worker=slot,last=0,boundary=0)
    if marker.is_file() and cohort_id and saved.get('cohort_id',saved.get('run_id'))!=cohort_id:
        raise ValueError(f'worker watermark cohort mismatch: {slot}')
    if run_id is not None and 'run_id' in saved and saved['run_id'] != run_id:
        raise ValueError(f'worker watermark run mismatch: {slot}')
    complete_seal(spool,folder,cohort_id,run_id)
    if saved['worker'] != slot or spool.ack < saved['last']:
        raise ValueError(f'worker spool behind published watermark: {slot}')
    last, boundary = saved['last'], saved['boundary']
    while last < spool.ack:
        path = folder/f'{last+1:020d}.jsonl'
        info = json.loads(path.with_suffix('.ready').read_bytes())
        if info.get('cohort_id',run_id if cohort_id else None)!=cohort_id or info['worker'] != slot or info['first'] != last+1 or not last < info['last'] <= spool.ack:
            raise ValueError(f'invalid unpublished worker segment: {path}')
        verify_input(path,info)
        last, boundary = info['last'], max(boundary,info['boundary'])
    mark = dict(worker=slot,last=last,boundary=boundary,stopped=False)
    if run_id is not None:
        mark['run_id'] = run_id
    if cohort_id:
        mark['cohort_id'] = cohort_id
    publish(marker,mark)
    return boundary
