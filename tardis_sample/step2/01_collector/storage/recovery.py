"""核對已提交位元組與封段改名結果。"""
from common.segments import first_seq
from .raw import StorageError
from .archive.retention import sync_directory


class Recovery:
    def recover_output(self):
        # 封存改名與游標提交之間崩潰時補登目錄；已確認原檔消失必須報錯。
        # 比對磁碟長度與已提交偏移，決定可接續開放段或補登已改名的封段。
        path, offset, written = self.db.execute('SELECT path,offset,written FROM output').fetchone()
        if not path: return
        current = self.root / path; sealed = current.with_suffix('')
        if current.exists():
            if current.stat().st_size < offset: raise StorageError('committed JSONL truncated')
            return
        if not sealed.exists():
            if offset: raise StorageError('committed JSONL missing')
            return
        if sealed.stat().st_size != offset: raise StorageError('sealed JSONL size mismatch')
        sync_directory(sealed.parent)
        with self.db:
            self.db.execute('INSERT OR IGNORE INTO segments(name,first_seq,last_seq) VALUES(?,?,?)',
                            (sealed.relative_to(self.root / 'raw').as_posix(), first_seq(sealed), written))
            self.db.execute('UPDATE output SET path=NULL,offset=0 WHERE id=1')
