"""將各代行情發布到獨立 history 目錄，核對現役歸檔身分後原子替換唯讀入口。"""
from collections import Counter
from contextlib import closing, contextmanager
import fcntl
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
from tempfile import TemporaryDirectory

from common import LOG
from common.channel_archive import archive_db, read_catalog
from ..audit.check import changes, configured
from ..audit.inputs import health_reports, shared_prefix, targets
from ..lib.combine import WINDOW_US
from ..lib.inventory import READ_ERRORS, read, relative
from ..lib.output import materialize, state
from .lanes import Lane
from .matching import Policy
from .residual import recorded_gaps, residual_lanes


def stock(items):
    # 原文、實體歸檔及 worker 分開加總。別名與前批被引用的邏輯筆數不再加一遍。
    fields = ('raw_files','raw_bytes','archive_files','archive_bytes','partial')
    totals = {k:sum(i.get(k,0) for i in items) for k in fields}
    workers = [w for item in items for w in item.get('workers',{}).values()]
    totals.update(directories=len(items), worker_files=sum(w['raw_files'] for w in workers),
                  worker_bytes=sum(w['raw_bytes'] for w in workers), worker_partial=sum(w['partial'] for w in workers))
    totals['market_file_bytes'] = totals['raw_bytes']+totals['archive_bytes']+totals['worker_bytes']
    return totals


def live_item(report, family):
    # 盤點可能先看見 fresh 的實體目錄，固定入口亦會出現在別名欄。
    fixed = str(Path(report['root'])/'merged'/family)
    found = [r for r in report['runs'] if fixed in (r['path'], *r.get('aliases',[]))]
    if len(found)!=1 or found[0].get('layout')!='continuous' or not found[0].get('through_seq'):
        raise ValueError(f'{fixed}: missing verified third-generation archive')
    return found[0]


def receipt(path, run, seq, through):
    # 正式交界固定到一個完整封段並記住原始摘要，後續追加其他段不會影響它。
    with read_catalog(archive_db(path),run) as db:
        end = db.execute('SELECT first,last,digest FROM sources WHERE last=? AND cleaned=1',(seq,)).fetchone()
        clock = db.execute('SELECT through_us FROM verified WHERE seq=?',(seq,)).fetchone()
    if not end or not clock or clock[0]<through:
        raise ValueError(f'{path}: missing live cut receipt at {seq}')
    return dict(first=end[0], seq=end[1], sha256=end[2], through_us=through)


def partitions(lanes):
    # 用所有可用區間的聯集分段，避免被較短的嵌套 run 製造假空檔。
    groups, high = [], 0
    for lane in sorted(lanes, key=lambda x:(x.info['first_us'],x.info['path'])):
        if not groups or lane.info['first_us'] > high+WINDOW_US:
            groups.append([])
        groups[-1].append(lane)
        high = max(high,lane.info['last_us'])
    return groups


def route_gaps(lanes, incident):
    # 逐來源列出跨批實測區間，也另外列出配置內全批未見的來源。靜默長度不能換算漏筆數。
    feeds = {}
    for lane in lanes:
        observed = lane.info.get('feeds',{})
        for name in sorted(configured(lane.item)-observed.keys()):
            incident(dict(kind='configured_not_observed', feed=name, input=lane.info['path'],
                          start_us=lane.info['first_us'], end_us=lane.info['last_us']))
        for name,(lo,hi,_) in observed.items():
            feeds.setdefault(name,[]).append((lo,hi,lane.info['path']))
    for name,spans in feeds.items():
        end, previous = None, None
        for lo,hi,path in sorted(spans):
            if end is not None and lo>end:
                incident(dict(kind='between_run_observations', feed=name, left=previous, right=path,
                              start_us=end, end_us=lo, duration_us=lo-end))
            if end is None or hi>end:
                end, previous = hi, path


class Incidents:
    def __init__(self, handle):
        # 數量無上限的異常逐筆寫入壓縮檔，記憶體只保留分類總數。
        self.handle, self.counts = handle, Counter()

    def __call__(self, info):
        # 首尾範圍與檔名讓 server 操作員可直接追查原段。
        self.handle.write(json.dumps(info,ensure_ascii=False,separators=(',',':'))+'\n')
        self.counts[info['kind']] += 1


def make_lanes(report, family, fixed, scratch, incident):
    # 只處理已停收席位，保留第一代尚未被完整引用的原段。活躍歸檔選最早已涵蓋交界的收據。
    base = Path(report['root'])
    inputs = list(targets(report,[family]))
    historical = [Lane(base,r,slot,scratch,incident) for r,slot in inputs if r is not fixed]
    historical.extend(residual_lanes(report,family,fixed,scratch,incident))
    if (fixed,None) not in inputs:
        raise ValueError('live archive omitted from selected sources')
    item = dict(fixed)
    if historical:
        required = max(s.info['last_us'] for s in historical)+WINDOW_US
        if fixed['through_us']<required:
            raise ValueError('live watermark still precedes the historical duplicate window; refresh inventory')
        with read_catalog(archive_db(Path(fixed['path'])),fixed['run_id']) as db:
            proof = db.execute('SELECT seq,through_us FROM verified WHERE seq>? AND seq<=? AND through_us>=? '
                               'ORDER BY seq LIMIT 1',(shared_prefix(fixed),fixed['through_seq'],required)).fetchone()
        if not proof:
            raise ValueError('live watermark does not yet cover the historical inputs and duplicate window; refresh inventory')
        item.update(through_seq=proof[0], through_us=min(proof[1],fixed['through_us']))
    live = Lane(base,item,None,scratch,incident)
    cut = receipt(live.root,live.run,live.end,item['through_us'])
    return [*historical,live], live, cut


def generate(report, family, dest, scratch):
    # 一家完成才發布。五家各有獨立成品與收據，重試時不重建已成功的交易所。
    fixed = live_item(report,family)
    periods, totals = [], Counter()
    with gzip.open(dest/'gaps.jsonl.gz','xt',encoding='utf-8') as out, closing(sqlite3.connect(scratch/'compare.db')) as db:
        incident = Incidents(out)
        lanes, live, cut = make_lanes(report,family,fixed,scratch,incident)
        policy = Policy(db,lanes,incident)
        for i,group in enumerate(partitions(lanes),1):
            name = f'period-{i:03}'
            policy.period = name
            policy.chains.clear()
            policy.activity.clear()
            LOG.info('event=history_period exchange=%s period=%s inputs=%s',family,name,[x.info['path'] for x in group])
            part = materialize(dest/name,group,scratch/f'copies-{i}.db',policy)
            (scratch/f'copies-{i}.db').unlink()
            lo, hi = min(s.info['first_us'] for s in group), max(s.info['last_us'] for s in group)
            if periods:
                if lo <= periods[-1]['last_us']+WINDOW_US:
                    raise ValueError('receive clock regression crosses planned periods')
                incident(dict(kind='between_periods',start_us=periods[-1]['last_us'],end_us=lo))
            periods.append(dict(path=name,run_id=part['run_id'],records=part['counts']['written'],first_us=lo,last_us=hi))
            totals.update(part['counts'])
        if live not in group:
            raise ValueError('final period must contain live input')
        route_gaps(lanes,incident)
        coverage = coverage_report(report,family,lanes,incident,policy)
        with gzip.open(dest/'daily-coverage.jsonl.gz','xt',encoding='utf8') as daily:
            for day in policy.days():
                daily.write(json.dumps(day,separators=(',',':'))+'\n')
    for name in ('gaps.jsonl.gz','daily-coverage.jsonl.gz'):
        with (dest/name).open('rb') as handle:
            os.fsync(handle.fileno())
    if any(s.info['last_us']+WINDOW_US>cut['through_us'] for s in lanes if s is not live):
        raise ValueError('historical receive time extends beyond the verified join')
    state.publish(dest/'coverage.json',coverage)
    view = dict(version=1,exchange=family,live_run_id=live.run,cut=cut,periods=periods,counts=dict(totals),
                inventory_utc=report['created_utc'],gap_counts=dict(incident.counts))
    state.publish(dest/'view.json',view)
    return view


def coverage_report(report, family, lanes, incident, policy):
    # 每個未採用的實體目錄都列出原因。空的失敗批次與有行情但缺驗證水位的批次分開呈現。
    items = [r for r in report['runs'] if r.get('exchange')==family]
    for r in items:
        if r.get('result') == 'unavailable' and not any(s.item['path']==r['path'] for s in lanes):
            incident(dict(kind='unavailable_input',input=r['path'],reason=r.get('error'),files=r.get('raw_files'),
                          sealed_archive_files=r.get('archive_files'),worker_files=sum(w['raw_files'] for w in r.get('workers',{}).values())))
    evidence = list(health_reports(report,[family]))
    for row in evidence:
        recorded_gaps(row,incident)
        for feed,counts in (row.get('merged_sequence_gaps') or {}).items():
            if any(counts.values()):
                incident(dict(kind='collector_reported_gap',feed=feed,input=row['path'],counts=counts,
                              reported_seq=row.get('reported_seq')))
    return dict(stock=stock(items),sources=[s.info for s in lanes],configuration=list(changes(report,[family])),
                archive_health=evidence,okx_detail_inputs=policy.indexed,okx_trades=[
                    dict(feed=f,outcome=o,count=n,example=policy.examples[f,o]) for (f,o),n in sorted(policy.outcomes.items())],
                inventory=[{k:r.get(k) for k in ('path','aliases','run_id','cohort_id','layout','result','error','read_from','through_seq',
                                                 'included_through','ready','partial','workers','archive_health')} for r in items])


@contextmanager
def history_home(base, family):
    # 只鎖本工具同一家發布作業。先辨認工具目錄，避免誤用已有的人工 history 備份。
    home = base/'history'
    if home.is_symlink():
        raise ValueError('history must be a physical directory')
    home.mkdir(exist_ok=True)
    fd = os.open(home,os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd,fcntl.LOCK_EX)
        marker = home/'.raw-history-v1'
        if not marker.exists():
            if any(home.iterdir()):
                raise ValueError('existing unmanaged history directory')
            marker.touch(exist_ok=False)
            state.sync_directory(home)
    finally:
        os.close(fd)
    with (home/f'.{family}.lock').open('a') as handle:
        fcntl.flock(handle,fcntl.LOCK_EX)
        yield home


def attach(base, live, dest, view, family):
    # 與 01 的歸檔換址共用短暫目錄鎖。只在發布連結瞬間持有，日常追加不取這把鎖。
    fd = os.open(live,os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd,fcntl.LOCK_SH)
        run = view['live_run_id']
        cut = view['cut']
        if ((base/'merged'/family).resolve() != live or not os.path.samestat(os.fstat(fd),live.stat()) or
                read(live/'manifest.json').get('run_id') != run or receipt(live,run,cut['seq'],cut['through_us']) != cut):
            raise ValueError('live identity or verified boundary changed before publication')
        link = live/'history'
        if os.path.lexists(link):
            if not link.is_symlink() or not link.resolve(strict=True).is_relative_to(base/'history'):
                raise ValueError('refusing to replace unrelated history entry')
            if link.resolve() == dest:
                return
            old = read(link/'view.json')
            if old.get('live_run_id') != run or old['inventory_utc']>=view['inventory_utc']:
                raise ValueError('a different or newer history is already published')
        with TemporaryDirectory(dir=live,prefix='.history-link-') as tmp:
            pending = Path(tmp)/'link'
            pending.symlink_to(os.path.relpath(dest,live),target_is_directory=True)
            os.replace(pending,link)
        state.sync_directory(live)
    finally:
        os.close(fd)


@contextmanager
def staging(version, family):
    # 停電留下的半份轉檔只可清理本工具同一份計畫的工作目錄，避免重試時暫存量倍增。
    path = version/f'.{family}.work'
    marker = path/'.job'
    owner = dict(plan=version.name,exchange=family)
    if os.path.lexists(path):
        if path.is_symlink() or not path.is_dir() or (any(path.iterdir()) and read(marker)!=owner):
            raise ValueError(f'{path}: unknown staging directory')
        shutil.rmtree(path)
    path.mkdir()
    state.publish(marker,owner)
    try:
        yield path
    finally:
        shutil.rmtree(path)


def publish(report, family):
    # 先寫全新版本再發布一個相對連結，02 已固定的舊版路徑仍然有效。
    base = Path(report['root']).resolve(strict=True)
    fixed = live_item(report,family)
    live = (base/'merged'/family).resolve(strict=True)
    if live != Path(fixed['path']).resolve(strict=True) or not live.is_relative_to(base):
        raise ValueError('merged target changed since inventory')
    tag = hashlib.sha256(json.dumps(report,sort_keys=True,separators=(',',':')).encode()).hexdigest()[:20]
    with history_home(base,family) as home:
        version = home/tag
        version.mkdir(exist_ok=True)
        dest = version/family
        if not dest.exists():
            with staging(version,family) as scratch:
                stage = scratch/'archive'
                stage.mkdir()
                try:
                    generate(report,family,stage,scratch)
                except READ_ERRORS as exc:
                    if (stage/'gaps.jsonl.gz').is_file():
                        shutil.copyfile(stage/'gaps.jsonl.gz',version/f'{family}.failed-gaps.jsonl.gz')
                    state.publish(version/f'{family}.failed.json',dict(exchange=family,error=str(exc),status='unpublished'))
                    raise
                stage.rename(dest)
                state.sync_directory(version)
        view = read(dest/'view.json')
        if view['live_run_id'] != fixed['run_id']:
            raise ValueError('staged archive does not match frozen inventory')
        attach(base,live,dest,view,family)
        return relative(dest), view
