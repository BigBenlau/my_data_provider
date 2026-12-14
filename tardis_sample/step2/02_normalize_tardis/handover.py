"""依每日 CSV 的實際事件時間合併兩個已獨立重播的來源。"""
from contextlib import closing
import csv
import json
from pathlib import Path
import shutil
import sqlite3
from tempfile import TemporaryDirectory

from common import LOG


def copy_data(source, stream):
    # 兩份 CSV 共用表頭，後接的檔案只複製資料列。
    with source.open('rb') as handle:
        handle.readline()
        shutil.copyfileobj(handle, stream)


def concatenate(first, second, merged):
    # 同日兩段的事件時間完全分開，可直接按先後複製原有列。
    with merged.open('wb') as stream, first.open('rb') as handle:
        shutil.copyfileobj(handle, stream)
        copy_data(second, stream)


def collect_rows(source, previous, bounds, db, prefix, tail):
    # 交集外的列直接串流到前後段，交集內逐列配對並保留同來源的出現次數。
    matched = 0
    with source.open(newline='', encoding='utf-8') as handle:
        rows = csv.reader(handle)
        header = next(rows)
        time_column, local_column = header.index('timestamp'), header.index('local_timestamp')
        if previous:
            prefix.writerow(header)
        for row in rows:
            timestamp = int(row[time_column])
            if timestamp < bounds[0]:
                prefix.writerow(row)
            elif timestamp > bounds[1]:
                tail.writerow(row)
            else:
                local = row.pop(local_column)
                payload = json.dumps(row, ensure_ascii=False, separators=(',', ':'))
                if not previous:
                    paired = db.execute('''UPDATE events SET available=0 WHERE rowid=(
                        SELECT rowid FROM events WHERE available=1 AND payload=? ORDER BY rowid LIMIT 1
                    )''', (payload,)).rowcount
                    if paired:
                        matched += 1
                        continue
                db.execute('INSERT INTO events VALUES (?,?,?,?)', (timestamp, payload, local, previous))
    return local_column, matched


def merge_overlap(old, new, bounds, work):
    # 在磁碟上按完整欄位比對，每份舊列最多抵銷一份新列，保留舊列的接收時間。
    merged, tail = work / 'merged', work / 'tail'
    with closing(sqlite3.connect(work / 'overlap.sqlite')) as db:
        db.executescript('''PRAGMA temp_store=FILE;
            CREATE TABLE events(ts INTEGER, payload TEXT, local TEXT, available INTEGER);
            CREATE INDEX unmatched ON events(payload) WHERE available=1;''')
        with merged.open('w', newline='', encoding='utf-8') as head, tail.open('w', newline='', encoding='utf-8') as end:
            prefix, suffix = csv.writer(head), csv.writer(end)
            collect_rows(old, True, bounds, db, prefix, suffix)
            local_column, matched = collect_rows(new, False, bounds, db, prefix, suffix)
            # 同時間按原來源順序，舊來源先寫；重建完整欄位以保存原始精度及空值。
            for payload, local in db.execute('SELECT payload,local FROM events ORDER BY ts,rowid'):
                row = json.loads(payload)
                row.insert(local_column, local)
                prefix.writerow(row)
        with merged.open('ab') as dest, tail.open('rb') as rest:
            shutil.copyfileobj(rest, dest)
    return matched


def merge_file(old, new, old_range, new_range, staging):
    # 比較同一市場、表格、商品及 UTC 日的實際事件時間，單側有資料時直接採用。
    if old_range is None:
        old.parent.mkdir(parents=True, exist_ok=True)
        new.replace(old)
        return 0
    if new_range is None:
        return 0
    low, high = max(old_range[0], new_range[0]), min(old_range[1], new_range[1])
    with TemporaryDirectory(dir=staging) as directory:
        work = Path(directory)
        merged = work / 'merged'
        matched = 0
        if low <= high:
            matched = merge_overlap(old, new, (low, high), work)
        else:
            first, second = (old, new) if old_range[1] < new_range[0] else (new, old)
            concatenate(first, second, merged)
        merged.replace(old)
    return matched


def merge_outputs(writer, incoming, report):
    # 每次發布一個完整檔案後才更新報告；單側獨有的日期只需移動 CSV。
    db = writer.journal.db
    for day,_ in writer.journal.targets.values():
        pattern = f'*/*/{day}_*.csv'
        writer.journal.merge_counts[day] = [db.execute(f'SELECT coalesce(sum(count),0) FROM {t} WHERE path GLOB ?',
                                                      (pattern,)).fetchone()[0] for t in ('files','incoming_files')]+[0]
    for new in incoming.root.glob('*/*/*.csv'):
        rel = str(new.relative_to(incoming.root))
        old_range = db.execute('SELECT low,high FROM files WHERE path=?', (rel,)).fetchone()
        stats = db.execute('SELECT count,low,high FROM incoming_files WHERE path=?', (rel,)).fetchone()
        matched = merge_file(writer.root / rel, new, old_range, stats[1:] if stats else None, incoming.root)
        new.unlink(missing_ok=True)
        if stats:
            count, low, high = stats
            writer.journal.save_counts({rel: (count - matched, low, high)})
            writer.total += count - matched
            report['matched_rows'] += matched
            if writer.journal.targets:
                writer.journal.merge_counts[new.name.split('_',1)[0]][2] += matched
            LOG.info('event=normalization_file_merged file=%s current_rows=%s matched_rows=%s', rel, count, matched)
