"""固定 server 清單裡的收據、原文及已停收席位，每條輸入保持原交付順序。"""
from contextlib import closing
import json
from tempfile import SpooledTemporaryFile

from common.protocol import ADAPTERS
from common.legacy_archive import References
from ..audit.inputs import identity, prepare, rows
from ..lib.inventory import READ_ERRORS, read, relative
from ..lib.sources import records, select


class Lane:
    def __init__(self, base, item, slot, scratch, incident, *, extra=None):
        # 核對指向的實體 run。每席 delivery_sequence 及各個舊正式 seq 分別計數。
        self.root, self.manifest = identity(base, item)
        self.slot, self.scratch, self.incident = slot, scratch, incident
        self.run, self.item = item['run_id'], item
        name = item['path'] + (f'/workers/{slot}' if slot else '')
        self.info = dict(path=name, run_id=self.run, cohort_id=item.get('cohort_id',self.run), exchange=item['exchange'],
                         layout=item.get('layout', 'unfinalized'), status=item['status'], slot=slot)
        self.interleaved = not slot and item.get('layout') == 'raw' and item['schema'] != 3
        if self.interleaved:
            self.archive, = select([self.root], item['exchange'])
            self.parts, self.start, self.end = [], 1, self.archive.high
            for _ in records(self.archive):
                pass
            lo, hi = self.archive.info['first_us'], self.archive.info['last_us']
        else:
            if extra:
                self.info.update(path=name+'/raw',layout='retired_raw')
                self.parts,self.start,self.end,self.archive = extra,extra[0][0],None,None
            else:
                self.parts, self.start, self.end, self.archive = prepare(base, item, slot)
            if self.archive:
                self.archive.info['keep_provenance'] = True
            lo, hi = self.edge(self.parts, min), self.edge(reversed(self.parts), max)
        self.info.update(first_us=lo, last_us=hi, first_seq=self.start, through_seq=self.end)
        partial = item['workers'][slot]['partial'] if slot else item['partial']
        if partial and not extra and not self.archive:
            self.notice('unsealed_files', files=partial)

    def notice(self, kind, **fields):
        # 每筆都有可回查的原路徑，完整清單串流至當家缺口報告。
        if self.incident is not None:
            self.incident(dict(kind=kind, input=self.info['path'], run_id=self.run, **fields))

    def preliminary(self):
        # OKX 建索引時會先讀一次相同的來源；實際歸檔時才記一次異常。
        saved, self.incident = self.incident, None
        try:
            yield from self.records()
        finally:
            self.incident = saved

    def edge(self, parts, bound):
        # 只用可以完整讀到段末的封段決定接收區間，毀損段在正式掃描時另外登記。
        for part in parts:
            try:
                with closing(rows(part, self.archive, self.slot, self.item)) as stream:
                    return bound(row['local_timestamp'] for row in stream)
            except READ_ERRORS:
                if self.archive:
                    raise
        raise ValueError(f'{self.info["path"]}: no readable sealed market input')

    def checked(self, part):
        # 歸檔的最終 SHA 失敗會令整個成品作廢。可搶救的舊原檔則先驗完整段才往外送。
        if self.archive:
            yield from rows(part, self.archive, self.slot, self.item)
            return
        with SpooledTemporaryFile(max_size=2*1024**2,dir=self.scratch) as spool, closing(self.originals(part)) as stream:
            while True:
                try:
                    row = next(stream, None)
                except READ_ERRORS as exc:
                    self.notice('unreadable_segment', first_seq=part[0], file=relative(part[1]), detail=str(exc))
                    return
                if row is None:
                    break
                spool.write(json.dumps(row, ensure_ascii=False, separators=(',', ':')).encode()+b'\n')
            spool.seek(0)
            for line in spool:
                yield json.loads(line)

    def originals(self, part):
        # 未發布的舊連續歸檔封段也可能只帶歷史引用，先讀回被引用的原段再保留原文。
        prior = self.manifest.get('predecessor')
        with closing(References(self.root,prior)) as refs, closing(rows(part,None,self.slot,self.item)) as stream:
            for row in stream:
                if 'archive_ref' in row:
                    if not prior:
                        raise ValueError('retired raw references missing predecessor')
                    if row.get('source_run_id')==prior['run_id'] and 'raw_patch' not in row:
                        row['_history_archive_origin'] = [self.item['predecessor']['path'],prior['run_id'],row['archive_ref'][-1]]
                    row = refs.resolve(row)
                    del row['archive_ref']
                    row.pop('raw_patch',None)
                yield row

    def source_rows(self):
        # 即使一整段讀壞也留下序號範圍，下一筆可用原文通知 02 重建行情狀態。
        if self.interleaved:
            for _, row in records(self.archive):
                yield row
            return
        expected, reset = self.start, False
        for part in self.parts:
            if part[0] < expected:
                raise ValueError(f'{self.info["path"]}: overlapping segments at {part[0]}')
            if part[0] > expected:
                self.notice('missing_input_seq', first_seq=expected, last_seq=part[0]-1)
                reset = True
            expected = part[0]
            for row in self.checked(part):
                if self.slot:
                    row.update(seq=row['delivery_sequence'], source_run_id=self.run, source_slot=self.slot,
                               source_cohort_id=self.item.get('cohort_id',self.run))
                if reset:
                    row['_history_gap'], reset = True, False
                expected += 1
                yield row
            reset |= expected == part[0]
        if self.end is not None and expected != self.end+1:
            if self.archive or self.slot and expected > self.end+1:
                raise ValueError(f'{self.info["path"]}: invalid verified sequence end {expected-1}, expected {self.end}')
            if expected>self.end+1 or self.item.get('error')=='unfinalized raw files or unknown count':
                self.notice('declared_count_mismatch',declared=self.end,last_observed_seq=expected-1)
            else:
                self.notice('missing_input_seq', first_seq=expected, last_seq=self.end)
        if self.item.get('error') == 'unfinalized raw files or unknown count':
            self.notice('unfinalized_tail', last_observed_seq=expected-1, declared=self.end)

    def records(self):
        # 所有原生時間保持原值。交錯比較只在同一路時鐘倒退時沿用上一個排序鍵。
        order = 0
        for row in self.source_rows():
            stamp = row.get('local_timestamp')
            if type(stamp) is not int or stamp <= 0:
                raise ValueError(f'{self.info["path"]}: invalid local_timestamp at {row["seq"]}')
            if row.get('kind') != 'event' and (ADAPTERS.get(row.get('exchange')) != self.info['exchange'] or
                    not row.get('symbol') or not row.get('channel') or not isinstance(row.get('raw'), str)):
                raise ValueError(f'{self.info["path"]}: invalid market envelope at {row["seq"]}')
            self.info['first_us'] = min(stamp, self.info['first_us'])
            self.info['last_us'] = max(stamp, self.info['last_us'])
            order = max(order, stamp)
            yield order, row
        meta = read(self.root/'manifest.json')
        if meta.get('run_id')!=self.run or meta.get('cohort_id',self.run)!=self.item.get('cohort_id',self.run):
            raise ValueError(f'{self.info["path"]}: input identity changed')
