"""用不可變的原歸檔收據，讀取首次換版前的歷史及交接期間的原文。"""
from contextlib import closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
from tempfile import TemporaryFile
from .channel_archive import archive_db, catalog_members, merged_lines


def predecessor(root, info):
    # 相對位置讓備份移機後仍能找到舊歸檔，容器則使用唯讀掛載。
    base = Path(os.environ.get('COLLECTOR_HISTORY') or Path(root).resolve().parents[1])
    path = base/info['path']
    m = json.loads((path/'manifest.json').read_bytes())
    if m['run_id']!=info['run_id'] or m['config']['family']!=info['family']:
        raise ValueError(f'{path}: predecessor identity mismatch')
    return path,m


@contextmanager
def verified(root, info, name, receipt):
    # 只用一個磁碟暫存段，核對原始成員、連續序號及完整 SHA-256 後才交付。
    old,_ = predecessor(root,info)
    members = catalog_members(archive_db(old),info['run_id'],name,tuple(receipt))
    first,last,digest = receipt
    expected = first
    actual = hashlib.sha256()
    with TemporaryFile() as spool:
        with closing(merged_lines(old/'archive',members,check_compressed=True)) as rows:
            for line in rows:
                if json.loads(line)['seq']!=expected:
                    raise OSError(f'{old}/{name}: predecessor sequence mismatch at {expected}')
                expected += 1
                actual.update(line)
                spool.write(line)
        if expected!=last+1 or actual.hexdigest()!=digest:
            raise OSError(f'{old}/{name}: predecessor count or SHA-256 mismatch')
        spool.seek(0)
        yield spool


class References:
    def __init__(self, root, info):
        # 新舊資料交錯時只為正在查閱的舊段建立磁碟偏移表，逐段釋放。
        self.root,self.info = root,info
        self.handle = self.key = None

    def close(self):
        # 切換來源或提早結束重播時一併關閉暫存檔。
        if self.handle:
            self.handle.__exit__(None,None,None)
            self.index.close()
            self.handle = self.key = None

    def lookup(self, ref):
        # 以原始 seq 定位個別成員，無需把整段 JSON 載入記憶體。
        name,first,last,digest,seq = ref
        if not first<=seq<=last:
            raise ValueError(f'{name}: predecessor reference outside receipt')
        if self.key!=ref[:4]:
            self.close()
            handle = verified(self.root,self.info,name,(first,last,digest))
            self.rows = handle.__enter__()
            self.handle = handle
            self.index = TemporaryFile()
            for _ in range(first,last+1):
                self.index.write(self.rows.tell().to_bytes(8,'little'))
                self.rows.readline()
            self.key = ref[:4]
        self.index.seek((seq-first)*8)
        self.rows.seek(int.from_bytes(self.index.read(8),'little'))
        return json.loads(self.rows.readline())

    def resolve(self, record):
        # 檔案中的引用與完整原文須同市場、商品和頻道，正式序號以新目錄為準。
        old = self.lookup(record['archive_ref'])
        if any(old[k]!=record[k] for k in ('exchange','channel','symbol','kind')):
            raise OSError(f'predecessor route mismatch at {record["seq"]}')
        raw = old['raw']
        if 'raw_patch' in record:
            begin,end,piece = record['raw_patch']
            raw = raw[:begin]+piece+raw[end:]
        return dict(record,raw=raw)


@contextmanager
def continuous_segment(root, manifest, name, receipt):
    # 舊前綴完全沿用原檔。交接段按引用還原原文，其後的純新段直接串流。
    info = manifest.get('predecessor')
    if info and receipt[1]<=info['prefix']:
        with verified(root,info,name,receipt) as rows:
            yield rows
    else:
        members = catalog_members(archive_db(root),manifest['run_id'],name,tuple(receipt))
        if not members:
            raise OSError(f'{name}: missing daily archive member')
        if len(members)==1 and (members[0][4]!=receipt[2] or members[0][3]!=receipt[1]-receipt[0]+1):
            raise OSError(f'{name}: mismatched daily archive receipt')
        with closing(merged_lines(root/'archive',members,check_compressed=True,decoded=True)) as rows:
            with closing(References(root,info)) as refs:
                yield (refs.resolve(r) if 'archive_ref' in r else r for r in rows)
