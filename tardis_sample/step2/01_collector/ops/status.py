"""只從已發布的 JSON 與 Docker 觀測各席位，不取得排程租約或執行修復。"""
from collections import Counter
import json
import os
from pathlib import Path
import subprocess
import time

from common import LOG
from common.protocol import FAMILIES
from ..runtime.redundancy import COLLECTOR_ROOT, feed_groups
from ..runtime.network.transport import key
from ..runtime.network.quiet_quote import CHECKING, FEED, QUIET, quiet_reason
from ..runtime.state import read, read_deployment
from ..storage.segments.cohorts import archive_root
from . import batch_docker as engine
from .capture_health import archive_issues
from .ws_health import SLOTS, activity, feed_snapshot, periodic, silence, worker_state


def seat_reason(cfg, state, feed, now):
    # 心跳與傳輸只證明通道可用，行情另外核對本 session 的寫盤收據。
    raw = state.get('feeds',{}).get(key(feed),{})
    if state.get('draining') or not 0<=now-state.get('updated',0)<=cfg['redundancy']['worker_timeout']:
        return 'worker_stale'
    if not raw.get('connected') or not raw.get('subscribed'):
        return 'unconfirmed'
    limit = silence(cfg,feed)
    if not limit:
        return 'quiet' if 0<=now-activity(raw)<=60 else 'control_stale'
    if key(feed)==FEED:
        reason = quiet_reason(raw,now,state.get('written',0),limit)
        if reason:
            return reason
    last = max(activity(raw),(raw.get('last_data_us') or 0)/1e6,(raw.get('session_started_us') or 0)/1e6)
    if 'last_activity_us' in raw and not periodic(feed) and now-last>75:
        return 'control_stale'
    if not 0<raw.get('durable',0)<=state.get('written',0):
        return 'awaiting_disk' if raw.get('last_delivery') else 'silent'
    if not 0<=now-raw.get('durable_us',0)/1e6<=limit:
        return 'silent'
    return 'healthy'


def coverage(cfg, states, now):
    # 每個商品獨立判斷。候選資訊不遮蓋兩席同時斷線或尚未落盤的事實。
    result = {}
    for group in feed_groups(cfg):
        lines = [s.get('lines',{}).get(group['id'],{}) for s in states.values()]
        for feed in group['feeds']:
            reasons = {slot:seat_reason(cfg,states[slot],feed,now) for slot in SLOTS}
            values = set(reasons.values())
            good = sum(v in ('healthy','quiet') for v in reasons.values())
            if key(feed)==FEED and values & (QUIET|CHECKING):
                if values<=QUIET:
                    label = 'quiet'
                elif 'healthy' in values or values & {'listed_quiet','verified_quiet'} and values - QUIET - CHECKING:
                    label = 'degraded'
                else:
                    label = 'suspect'
            elif values=={'silent'} and not periodic(feed):
                label = 'quiet'
            elif not good:
                label = 'uncovered'
            elif good==1:
                label = 'degraded'
            elif any(line.get('suspect') for line in lines):
                label = 'suspect'
            elif any(line.get('feeds') for line in lines):
                label = 'recovering'
            else:
                label = 'quiet' if 'quiet' in values else 'healthy'
            result[key(feed)] = dict(status=label,seats=reasons)
    return result


def observe(worker, status, peer, previous):
    # 雙席同時判讀並共享恢復優先級。A 正常時由 A 記錄，A 失聯時由 B 記錄。
    now = time.time()
    states = {worker.worker_id:status,('B' if worker.worker_id=='A' else 'A'):peer}
    status['coverage'] = coverage(worker.config,states,now)
    warming = now-worker.started<worker.options['heartbeat_seconds']
    before = worker.uncovered
    worker.uncovered = set() if warming else {n for n,v in status['coverage'].items() if v['status']=='uncovered'}
    missing = worker.uncovered-before
    for line in worker.lines.values():
        if any(key(feed) in missing for feed in line.base['feeds']):
            line.priority_changed.set()
    leader = worker.worker_id=='A' or now-peer.get('updated',0)>worker.options['worker_timeout']
    for name,value in status['coverage'].items():
        old = previous.get('coverage',{}).get(name,{})
        changed = old.get('status')!=value['status']
        value['since'] = now if changed else old.get('since',now)
        first = previous.get('warming') and value['status']=='uncovered'
        if not leader or not (changed or first) or warming:
            continue
        if {old.get('status'),value['status']} <= {'healthy','quiet','recovering',None}:
            continue
        market,symbol,channel = name.split('/')
        details = dict(start=old.get('since',now),end=now,previous=old.get('status'),current=value['status'],
                       deliveries={s:v.get('feeds',{}).get(name,{}).get('durable',0) for s,v in states.items()})
        emit = LOG.error if value['status']=='uncovered' else LOG.info if value['status']=='healthy' else LOG.warning
        emit('event=coverage_changed feed=%s transition=%s',name,details)
        worker.event(dict(exchange=market,symbol=symbol,channel=channel),'coverage_changed',**details)
    status['warming'] = warming
    if now>=getattr(worker,'next_summary',0):
        LOG.info('event=capture_summary slot=%s written=%s queue_bytes=%s coverage=%s',
                 worker.worker_id,status['written'],status['memory_bytes'],dict(Counter(v['status'] for v in status['coverage'].values())))
        worker.next_summary = now+60


def deployment(parent, ex):
    # 先看實際已註冊的新席位，交接未進行的交易所仍取上一批。
    job = read_deployment(parent/'.rotation.json')
    active = read_deployment(parent/'.active-run.json')
    choices = [job.get('target'),job.get('new'),job.get('old'),active.get('path')]
    for path in choices:
        if path and (Path(path)/ex/'manifest.json').is_file():
            return Path(path)
    raise ValueError('no active batch or rotation for '+ex)


def docker_snapshot():
    # 整輪只讀一次 Docker。缺少 daemon 權限時保留原始監控，不捏造容器健康資訊。
    items = engine.containers()
    ids = [c['Id'] for c in items if c['State']['Running'] and
           c['Config']['Labels'].get('com.docker.compose.project','').startswith('step2-')]
    metrics = {}
    if ids:
        raw = subprocess.check_output(['docker','stats','--no-stream','--no-trunc','--format','{{json .}}',*ids],
                                      text=True,timeout=8,stderr=subprocess.PIPE)
        metrics = {row['ID']:dict(memory=row['MemUsage'],cpu=row['CPUPerc']) for row in map(json.loads,raw.splitlines())}
    for item in items:
        metrics.setdefault(item['Id'],{}).update(restarts=item.get('RestartCount'))
    return items,metrics


def read_seat(source, slot, prior):
    # 舊版缺少逐線資料時只計已連線的獨立 session，持久證據仍要屬於同一個會話。
    state = worker_state(source,slot)
    lines = state.get('lines',{})
    feeds = state.get('feeds',{})
    old = prior.get(slot,{})
    for name,value in feeds.items():
        if 'durable' not in value:
            same = old.get('started')==state.get('started')
            prev = old.get('feeds',{}).get(name,{}) if same else {}
            sample = feed_snapshot(value,prev,state.get('written',0))
            value.update(durable=sample['durable'],durable_us=sample['durable_us'])
    state['ws'] = len({v['session'] for v in feeds.values() if v.get('connected') and v.get('session') not in ('','rest',None)})
    state['candidates'] = sum(bool(v.get('candidate') or v.get('feeds')) for v in lines.values())
    return state


def report(parent, ex, now, docker):
    # 讀取已發布的健康資料及歸檔水位，沒有運行中的 worker 時如實標明缺席。
    root = deployment(parent,ex)
    source = root/ex
    m = read(source/'manifest.json')
    archive = archive_root(source) if m.get('archive_id') else source
    prior = read(source/'_state/ws-health.json').get('samples',{})
    states = {s:read_seat(source,s,prior) for s in SLOTS}
    now = max(now,time.time())
    feeds = coverage(m['config'],states,now)
    newest = max(states.values(),key=lambda s:s.get('updated',0))
    for name,entry in feeds.items():
        old = newest.get('coverage',{}).get(name,{})
        if old.get('status')==entry['status']:
            entry['seconds'] = max(0,int(now-old['since']))
    for slot,state in states.items():
        state['sealed'] = read(source/'workers'/slot/'sealed.json')
        state.pop('coverage',None)
    info = read(archive/'_state/archive-health.json')
    info['issues'] = archive_issues(archive,now)
    mark = read(archive/'_state/verified.json')
    info['lag_seconds'] = round(now-mark['through_us']/1e6,1) if mark.get('through_us') else None
    roles = {}
    if docker:
        items,metrics = docker
        roles = engine.running_roles(root,ex,items)
        for role in roles.values():
            role.update(metrics.get(role['id'],{}))
    return dict(batch=os.path.relpath(root),run_id=m['run_id'],archive_id=m.get('archive_id'),coverage=feeds,
                workers=states,archive=info,quota=newest.get('quota'),rest=newest.get('rest'),docker=roles)


def summary(ex, row):
    # 表格只將持久且新鮮的行情列入分子，安靜及無覆蓋另列。
    if 'error' in row:
        return f"{ex:<10} {row['error']}"
    feeds = row['coverage']
    counts = [sum(v['seats'][s]=='healthy' for v in feeds.values()) for s in SLOTS]
    down = sum(v['status']=='uncovered' for v in feeds.values())
    quiet = sum(v['status']=='quiet' for v in feeds.values())
    ws = sum(w['ws'] for w in row['workers'].values())
    trials = sum(w['candidates'] for w in row['workers'].values())
    limit = (row.get('quota') or {}).get('windows',{}).get('300')
    quota = f"{limit['used']}/{limit['limit']}" if limit else '?'
    archive = 'CHECK' if row['archive']['issues'] else 'OK'
    return (f"{ex:<10} {counts[0]:2}/{len(feeds):<4} {counts[1]:2}/{len(feeds):<4} {down:>4} {quiet:>5} "
            f"{ws:>4} +{trials:<3} {quota:>8}  {archive}")


def status(args):
    # 完全唯讀，不呼叫排程初始化、Docker 修復、換批或寫入任何健康檔。
    if args.watch is not None and args.watch<=0:
        raise ValueError('--watch must be positive')
    parent = COLLECTOR_ROOT/'output/raw'
    while True:
        rows = {}
        docker_error = None
        try:
            docker = docker_snapshot()
        except (OSError,ValueError,RuntimeError,subprocess.SubprocessError) as exc:
            docker,docker_error = None,str(exc)
        for ex in ([args.exchange] if args.exchange else FAMILIES):
            try:
                rows[ex] = report(parent,ex,time.time(),docker)
            except (OSError,ValueError,KeyError,TypeError) as exc:
                rows[ex] = dict(error=str(exc))
        if args.json:
            print(json.dumps(dict(exchanges=rows,docker_error=docker_error),ensure_ascii=False),flush=True)
        else:
            print('Exchange   A       B       Down Quiet   WS Trial    Quota  Archive')
            for ex,row in rows.items():
                print(summary(ex,row))
                for name,entry in row.get('coverage',{}).items():
                    if entry['status'] not in ('healthy','quiet'):
                        print(' ',name,entry['status'],entry['seats'],entry.get('seconds','?'),'s')
                for issue in row.get('archive',{}).get('issues',[]):
                    print(' ',issue)
            if docker_error:
                print('Docker unavailable',docker_error)
        if args.watch is None:
            return int(any('error' in row for row in rows.values()))
        time.sleep(args.watch)
