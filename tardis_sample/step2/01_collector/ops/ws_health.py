"""以兩席各自的實際收訊及寫盤證據診斷，單一交易所同時只允許一個修復意圖。"""
from contextlib import nullcontext
import os
from pathlib import Path
import signal
import uuid

from ..runtime.capture import exclusive
from ..runtime.leadership import read, publish
from ..runtime.network.transport import adapter, key
from ..runtime.redundancy import feed_groups

SLOTS = ('A','B')
SPARSE = {'allLiquidation','forceOrder','liquidation-orders'}


def silence(config, feed):
    # 稀疏清算靠同商品另一席的多次進度辨識；兩邊同時安靜不推論漏收。
    market,channel = feed['exchange'],feed['channel']
    if channel in SPARSE:
        return None
    limit = adapter(market).replica_silence_seconds.get(channel)
    if market.startswith('binance'):
        limit = config.get('stale_seconds',{}).get('depth' if channel.startswith('depth@') else channel,limit)
    return limit or config.get('ws_quiet_seconds',120)


def snapshot(state, prev, now, options):
    # 將本次及上次 heartbeat 配對，進入佇列的行情須見寫盤序號才算持久進度。
    written = state.get('written',0)
    same = prev.get('started')==state.get('started')
    last_write = prev.get('last_write',now) if same and written==prev.get('written') else now
    stalled = state.get('enqueued',0)>written and now-last_write>=options['repair_grace_seconds']
    fresh = bool(state) and not state.get('draining') and now-state.get('updated',0)<=options['worker_timeout']
    result = dict(started=state.get('started'),written=written,last_write=last_write,fresh=fresh,stalled=stalled,feeds={})
    for name,value in state.get('feeds',{}).items():
        old = prev.get('feeds',{}).get(name,{}) if same else {}
        session = value.get('session')
        seq = value.get('last_delivery') or 0
        before = old.get('seq',0) if old.get('session')==session else 0
        durable = max((n for n in (seq,before) if n<=written),default=0)
        old_durable = old.get('durable',0) if before else 0
        result['feeds'][name] = dict(session=session,seq=seq,durable=max(durable,old_durable),
            progress=bool(before and durable>old_durable),streak=0)
    return result


def diagnose(config, groups, states, samples, prev, now):
    # 心跳、磁碟、雙邊靜默與單邊落後分開呈報；控制訊息無法滿足收訊條件。
    issues = {who:[] for who in SLOTS}
    choices = []
    opts = config['redundancy']
    for who,peer in (('A','B'),('B','A')):
        own,other = samples[who],samples[peer]
        if not own['fresh']:
            issues[who].append(f'{who}: heartbeat stale or worker draining')
            continue
        if own['stalled']:
            issues[who].append(f'{who}: durable spool stalled')
        for group in groups:
            for feed in group['feeds']:
                name = key(feed)
                raw = states[who].get('feeds',{}).get(name,{})
                s = own['feeds'].get(name,{})
                p = other['feeds'].get(name,{})
                if not raw.get('connected') or not raw.get('subscribed'):
                    issues[who].append(f'{who}/{name}: disconnected or subscription unconfirmed')
                    continue
                age = now-(raw.get('last_data_us') or raw.get('session_started_us') or 0)/1e6
                limit = silence(config,feed)
                old = prev.get(who,{}).get('feeds',{}).get(name,{})
                stuck = s.get('session')==old.get('session') and s.get('seq')==old.get('seq')
                ahead = stuck and age>=opts['repair_grace_seconds'] and p.get('progress') and other['fresh'] and not other['stalled']
                s['streak'] = old.get('streak',0)+1 if ahead else 0
                if s['streak']>=2 and not own['stalled']:
                    issues[who].append(f'{who}/{name}: peer receiving durable events while this feed is stalled')
                    choices.append((who,group['id'],name,s['session']))
                elif limit and age>limit:
                    issues[who].append(f'{who}/{name}: market data stale')
    return issues,choices


def durable_samples(value, state, since):
    # 篩掉試線前、尚未落盤及重複的身分，回傳可比對的原生樣本。
    return {token:strong for second,token,seq,strong in value.get('probe',())
            if second>=since and seq<=state.get('written',0)}


def verified(trial, group, states, samples, opts, now):
    # 群組每個訂閱都核對候選與另一席，強身分需重疊，弱身分需雙邊多筆真實行情。
    who = trial['worker']
    peer = 'B' if who=='A' else 'A'
    reply = states[who].get('lines',{}).get(group['id'],{})
    if reply.get('token')!=trial['token'] or now-trial['since']<opts['verify_seconds']:
        return
    sessions = set()
    for feed in group['feeds']:
        name = key(feed)
        cand = reply['feeds'].get(name,{})
        other = states[peer].get('feeds',{}).get(name,{})
        if not all(v.get('connected') and v.get('subscribed') for v in (cand,other)):
            return
        sessions.add(cand.get('session'))
        recent = max(trial['since'],now-max(opts['verify_seconds'],2*opts['repair_grace_seconds']))
        if any((v.get('last_data_us') or 0)<recent*1e6 for v in (cand,other)):
            return
        a = durable_samples(cand,states[who],recent)
        b = durable_samples(other,states[peer],recent)
        if not a or not b:
            return
        if any(a.values()) or any(b.values()):
            if sum(a[t] and b.get(t,False) for t in a)<opts['match_events']:
                return
        elif min(len(a),len(b))<opts['match_events']:
            return
    if len(sessions)==1 and all(v['fresh'] and not v['stalled'] for v in samples.values()):
        return sessions.pop()


def update_trial(plan, groups, states, samples, choices, opts, now):
    # 同一交易所只有一個待決操作；到期、恢復或換 session 都撤回並保留冷卻期。
    trial = plan.get('trial')
    if trial:
        who = trial['worker']
        own = states[who]
        raw = own.get('feeds',{}).get(trial['feed'],{})
        reply = own.get('lines',{}).get(trial['group'],{})
        completed = reply.get('completed')==trial['token']
        expired = now>=trial['expires'] or raw.get('session')!=trial['old_session']
        recovered = raw.get('last_data_us',0) and raw['last_data_us']>trial['since']*1e6
        if completed or expired or recovered or not all(v['fresh'] and not v['stalled'] for v in samples.values()):
            plan.update(trial=None,cooldown_until=now+opts['repair_cooldown_seconds'],
                        last_result='promoted' if completed else 'cancelled',last_worker=who)
        elif trial['action']=='open':
            session = verified(trial,groups[trial['group']],states,samples,opts,now)
            if session:
                trial.update(action='promote',new_session=session,expires=min(trial['expires'],now+max(15,3*opts['heartbeat_seconds'])))
        return
    if now>=plan.get('cooldown_until',0) and choices:
        who,gid,name,session = choices[0]
        plan['trial'] = dict(action='open',worker=who,group=gid,feed=name,old_session=session,
                             since=now,expires=now+opts['candidate_timeout'],token=uuid.uuid4().hex)


def restart_own(slot, state):
    # Docker healthcheck 在該容器 PID namespace 執行，只送 SIGTERM 給自己的 capture 入口正常封段。
    pid = state.get('pid',0)
    if pid<=1 or not Path('/.dockerenv').is_file():
        return False
    try:
        args = Path(f'/proc/{pid}/cmdline').read_bytes().decode().split('\0')
        i = args.index('--slot')
        if args[i+1]!=slot or not any(Path(arg).name=='01_collect.py' for arg in args) or 'capture' not in args:
            return False
        stat = Path(f'/proc/{pid}/stat').read_text().rsplit(')',1)[1].split()
        boot = next(int(line.split()[1]) for line in Path('/proc/stat').read_text().splitlines() if line.startswith('btime '))
        if boot+int(stat[19])/os.sysconf('SC_CLK_TCK') > state['started']+1:
            return False
        os.kill(pid,signal.SIGTERM)
    except (OSError,IndexError,ValueError):
        return False
    return True


def heartbeat_repair(plan, slot, states, samples, issues, opts, now):
    # 只有另一席持續收訊落盤、該席連續失聯且無候選線，才要求自己的容器正常退出。
    peer = 'B' if slot=='A' else 'A'
    state = states[slot]
    silent = bool(state) and not state.get('draining') and now-state.get('updated',now)>3*opts['worker_timeout']
    safe_peer = not issues[peer] and any(f['progress'] for f in samples[peer]['feeds'].values())
    if silent and plan.get('restart_generation')==[slot,state.get('started')]:
        if now>=plan.get('cooldown_until',0):
            msg = f'{slot}: graceful restart unconfirmed; operator attention required'
            if msg not in issues[slot]:
                issues[slot].append(msg)
            plan['last_result'] = 'restart_unconfirmed'
        return
    if not silent or not safe_peer or plan.get('trial') or now<plan.get('cooldown_until',0):
        return
    if restart_own(slot,state):
        plan.update(restart_generation=[slot,state.get('started')],last_result='requested_graceful_restart',
                    last_worker=slot,cooldown_until=now+opts['candidate_timeout'])


def worker_state(root, slot):
    # 損壞或錯席的心跳無法證明健康，兩路各自判斷。
    try:
        state = read(root/'workers'/slot/'health.json')
    except (ValueError,OSError):
        return {}
    return state if isinstance(state,dict) and state.get('worker')==slot else {}


def check(root, config, slot, now, repair=False):
    # 只有控制面短暫加鎖；兩個 Docker 探針共用一次觀測及一份交接決策，行情寫入獨立。
    groups = {g['id']:g for g in feed_groups(config)}
    opts = config['redundancy']
    path = root/'_state/ws-health.json'
    with exclusive(root/'_state/ws-health.lock',wait=True) if repair else nullcontext():
        states = {s:worker_state(root,s) for s in SLOTS}
        plan = read(path)
        prev = plan.get('samples',{})
        current = {s:snapshot(states[s],prev.get(s,{}),now,opts) for s in SLOTS}
        issues,choices = diagnose(config,groups.values(),states,current,prev,now)
        if repair:
            if now-plan.get('checked',0)>=max(1,opts['heartbeat_seconds']):
                update_trial(plan,groups,states,current,choices,opts,now)
                plan.update(checked=now,samples=current,issues=issues)
            else:
                current,issues = plan['samples'],plan['issues']
            heartbeat_repair(plan,slot,states,current,issues,opts,now)
            publish(path,plan)
        return [msg for s in ((slot,) if slot else SLOTS) for msg in issues[s]]
