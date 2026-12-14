"""正式原文寫入與封段提交，接續已確認的游標。"""
from itertools import groupby
import json
import os
from pathlib import Path
import time
from common import utc
from common.segments import first_seq
from .archive.retention import sync_directory


from .recovery import Recovery


class Outbox(Recovery):
    def output_path(self, day, received):
        # 目錄依原始接收日分開，檔名的序號仍沿用全 run 提交順序。
        self.recover_output()
        written, path, offset, opened = self.db.execute('SELECT written,path,offset,opened FROM output').fetchone()
        if path and (Path(path).parent.name != day or time.time() - opened >= self.options['segment_seconds']):
            self.seal()
            path = None
        if not path:
            directory = self.root / 'raw' / day
            if not directory.exists():
                directory.mkdir()
                sync_directory(directory.parent)
            name = f'{written + 1:012d}_{utc(received, "%Y-%m-%dT%H%M%S")}.jsonl.part'
            path = f'raw/{day}/{name}'
            with self.db:
                self.db.execute('UPDATE output SET path=?,offset=0,opened=? WHERE id=1', (path, time.time()))
            offset = 0
        # 回傳目前可寫的檔案和已提交的位元組偏移，寫入端從該處接續。
        return self.root / path, offset

    def flush(self):
        # 即使單批跨日或交錯遲到，每個已發布分段也只能含一個接收日。
        # 從 outbox 依正式序號取行，同一批的日期切換也會引發分段。
        query = ('SELECT o.seq,o.payload,s.received FROM outbox o LEFT JOIN seen s ON s.seq=o.seq ORDER BY o.seq')
        rows = self.db.execute(query).fetchall()
        for _, group in groupby(rows, key=self.receive_day_number):
            batch = list(group)
            received = self.receive_time(batch[0])
            self.write_segment(batch, utc(received), received)

    @staticmethod
    def receive_time(row):
        # 若去重索引已封存，待交付原文仍足以復原其接收時間。
        # 優先取索引中的微秒時間，缺欄時解碼 payload 的 local_timestamp。
        return row[2] if row[2] is not None else json.loads(row[1])['local_timestamp']

    def receive_day_number(self, row):
        # 以整數微秒切在 UTC 午夜，正常高流量路徑無須逐筆格式化日期。
        # 用日編號判斷相鄰提交是否同日，真正開檔時才建立日期字串。
        return self.receive_time(row) // 86_400_000_000

    def write_segment(self, rows, day, received):
        # 每組先同步 JSONL 再更新偏移；跨日寫入失敗時可從剩餘 outbox 接續。
        # 先截回已確認的偏移並同步新位元組，再用交易移除已寫入的 outbox 列。
        path, offset = self.output_path(day, received)
        exists = path.exists()
        with path.open('r+b' if exists else 'w+b') as handle:
            handle.truncate(offset); handle.seek(offset)
            for _, payload, _ in rows: handle.write((payload + '\n').encode())
            handle.flush(); os.fsync(handle.fileno()); position = handle.tell()
        if not exists:
            sync_directory(path.parent)
        with self.db:
            self.db.execute('UPDATE output SET written=?,offset=? WHERE id=1', (rows[-1][0], position))
            self.db.execute('DELETE FROM outbox WHERE seq<=?', (rows[-1][0],))

    def sealed_cursor(self):
        # 靜默期間仍封存已到期的最後一段，按需匯出不必等待下一筆行情。
        path, opened = self.db.execute('SELECT path,opened FROM output').fetchone()
        if path and (time.time() - opened >= self.options['segment_seconds'] or
                     Path(path).parent.name != utc(time.time_ns() // 1000)):
            self.seal()
        # 回傳已封存的最高序號，匯出端以它限制可讀範圍。
        return self.db.execute('SELECT coalesce(max(last_seq),0) FROM segments').fetchone()[0]

    def seal(self):
        # 完成段才能交給歸檔器；已提交偏移以外的尾端不可發布。
        path, offset = self.db.execute('SELECT path,offset FROM output').fetchone()
        if not path: return
        target = self.root / path
        if not offset:
            # 開檔後首批尚未提交，不發布空段或未確認的尾端。
            target.unlink(missing_ok=True)
            with self.db:
                self.db.execute('UPDATE output SET path=NULL,offset=0 WHERE id=1')
            return
        if not target.exists():
            self.recover_output()
            return
        with target.open('r+b') as handle:
            handle.truncate(offset); handle.flush(); os.fsync(handle.fileno())
        # 把已同步的 .part 原子改名後才登記位置；空段可直接移除。
        os.replace(target, target.with_suffix(''))
        sync_directory(target.parent)
        with self.db:
            written = self.db.execute('SELECT written FROM output').fetchone()[0]
            name = target.with_suffix('').relative_to(self.root / 'raw').as_posix()
            self.db.execute('INSERT OR IGNORE INTO segments(name,first_seq,last_seq) VALUES(?,?,?)', (name, first_seq(name), written))
            self.db.execute('UPDATE output SET path=NULL,offset=0 WHERE id=1')
