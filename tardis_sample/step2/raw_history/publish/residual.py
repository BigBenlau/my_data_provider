"""查舊合併器留下的獨立封段及收回工作庫前匯出的缺口。"""
import gzip
import hashlib
import json
from pathlib import Path

from common.channel_archive import archive_db, read_catalog
from common.segments import disk_names, first_seq, open_raw
from ..audit.inputs import identity
from ..lib.inventory import READ_ERRORS, read, relative


def unmatched_files(root, item, incident):
    # 可指向正式收據的舊原檔先比對未壓縮 SHA。超出正式水位的完整檔另作一條輸入。
    paths = sorted(disk_names(root,'*.jsonl*'))
    sealed = [p for p in paths if p.endswith(('.jsonl','.jsonl.gz'))]
    if len(sealed)!=item['raw_files']:
        raise ValueError(f'{root}: retired raw file count changed; refresh inventory')
    extra, overlap = [], []
    with read_catalog(archive_db(root),item['run_id']) as db:
        for name in sealed:
            path, seq = root/'raw'/name, first_seq(name)
            proof = db.execute('SELECT first,last,digest FROM sources WHERE first=? AND last<=? AND cleaned=1',
                               (seq,item['through_seq'])).fetchone()
            if proof:
                try:
                    with open_raw(path,proof):
                        continue
                except READ_ERRORS as exc:
                    incident(dict(kind='retired_raw_receipt_mismatch',file=relative(path),first_seq=seq,reason=str(exc)))
            extra.append((seq,path))
            if seq<=item['through_seq']:
                overlap.append((seq,proof[1] if proof else item['through_seq']))
    for name in set(paths)-set(sealed):
        incident(dict(kind='unsealed_retired_archive_file',file=relative(root/'raw'/name),run_id=item['run_id']))
    return sorted(extra),overlap


def residual_lanes(report, family, fixed, scratch, incident):
    # 不碰當前合併器的 outbox 與開放段。只讀已退休歸檔中的殘存 raw。
    from .lanes import Lane
    for item in report['runs']:
        if (item is fixed or item.get('exchange')!=family or not item.get('through_seq') or
                item.get('layout') not in ('channel','daily','continuous') or not (item['raw_files'] or item['partial'])):
            continue
        root,_ = identity(Path(report['root']),item)
        parts,overlap = unmatched_files(root,item,incident)
        if parts:
            lane = Lane(Path(report['root']),item,None,scratch,incident,extra=parts)
            lane.info['receipt_overlap'] = overlap
            yield lane


def recorded_gaps(row, incident):
    # 只將標記為未覆蓋或待核對的舊異常轉入報告。成功結案的收據可核對匯出檔的 SHA。
    if not row.get('incident_rows_all_workers'):
        return
    state = Path(row['path'])/'_state'
    proof = read(state/'reclaim.json')['incidents']
    digest, count = hashlib.sha256(), 0
    with gzip.open(state/'incidents.jsonl.gz','rb') as records:
        for line in records:
            digest.update(line)
            if count >= proof['counts']['gaps']:
                continue
            data = json.loads(line)
            if data.pop('table')!='gaps':
                raise ValueError(f'{state}: gap export count mismatch')
            count += 1
            if data['resolved'] in (0,2):
                incident(dict(kind='merged_native_gap' if data['worker']=='__merged__' else 'worker_native_gap',
                              input=row['path'],status='pending' if data['resolved']==0 else 'uncovered',**data))
    if digest.hexdigest()!=proof['sha256'] or count!=proof['counts']['gaps']:
        raise ValueError(f'{state}: historical incident checksum mismatch')
