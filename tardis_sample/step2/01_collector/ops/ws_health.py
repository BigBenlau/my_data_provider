"""以兩席各自的實際收訊及寫盤證據診斷，單一交易所同時只允許一個修復意圖。"""
from contextlib import nullcontext
import os
from pathlib import Path
import signal
import uuid

from ..runtime.state import exclusive, read, publish
from ..runtime.network.transport import adapter, key
from ..runtime.network.quiet_quote import FEED, QUIET, CHECKING, confirmed_quiet, quiet_reason
from ..runtime.redundancy import feed_groups

SLOTS = ('A','B')
SPARSE = {'allLiquidation','forceOrder','liquidation-orders'}
RECONNECT_GRACE_SECONDS = 60


def silence(config, feed):
    # 稀疏清算靠同商品另一席的多次進度辨識；兩邊同時安靜不推論漏收。
    market,channel = feed['exchange'],feed['channel']
    if channel in SPARSE:
        return None
    limit = adapter(market).replica_silence_seconds.get(channel)
    if market.startswith('binance'):
        limit = config.get('stale_seconds',{}).get('depth' if channel.startswith('depth@') else channel,limit)
    return limit or config.get('ws_quiet_seconds',120)


def activity(value):
    # 稀疏來源可依實際控制回覆或同市場級訂閱的合法推播證明存活。
    return max(value.get('last_control_us') or 0,value.get('last_activity_us') or 0)/1e6


def periodic(feed):
    # 這些來源有更新節奏或深度鏈，兩席停滯須確認，不以安靜成交解釋。
    return feed['channel'] in ('depth@0ms','depth@100ms','bookTicker','books','bbo-tbt',
                               'orderbook.1','orderbook.50','markPrice@1s','level2_batch','orderbook')


def feed_snapshot(value, old, written):
    # 最近一筆在佇列中時，仍可用同一 session 的上一筆確認落盤及收訊時間。
    session = value.get('session')
    previous = old if old.get('session') == session else {}
    seq = value.get('last_delivery') or 0
    data_us = value.get('last_data_us') or 0
    durable = previous.get('durable', 0)
    durable_us = previous.get('durable_us', 0)
    first = value.get('first_delivery') or 0, value.get('first_data_us') or 0
    for number, received in (first,(value.get('durable',0),value.get('durable_us',0)),(previous.get('seq', 0), previous.get('data_us', 0)), (seq, data_us)):
        if 0 < number <= written and number >= durable:
            durable, durable_us = number, received
    advanced = bool(previous.get('seq') and durable > previous.get('durable', 0))
    return dict(session=session, seq=seq, data_us=data_us, durable=durable, durable_us=durable_us,
                progress=advanced, streak=0)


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
        result['feeds'][name] = feed_snapshot(value, old, written)
    return result


def recently_durable(sample, name, now, limit):
    # 只接受已落盤的行情及其原本接收時間，心跳和控制封包不算進度。
    feed = sample['feeds'].get(name, {})
    received = feed.get('durable_us', 0)
    return (sample['fresh'] and not sample['stalled'] and 0 < feed.get('durable', 0) <= sample['written']
            and received > 0 and 0 <= now - received/1e6 <= limit)


def reconnect_issue(raw, sample, old, now, limit):
    # 重試握手沿用同一個失聯起點，常態頻道在確認訂閱並有新行情落盤後才結束寬限。
    confirmed = raw.get('connected') and raw.get('subscribed')
    since = old.get('unconfirmed_since')
    if confirmed and (not limit or since is None or sample.get('durable_us', 0) >= since*1e6):
        return None
    sample['unconfirmed_since'] = now if since is None else since
    return 'waiting for durable market data after reconnect' if confirmed else 'disconnected or subscription unconfirmed'


def joint_silence(feed, raw, peer, other, now, limit):
    # 同商品兩席都保持訂閱且均無新成交才列為安靜，缺少任一證據仍列異常。
    return (not periodic(feed) and raw.get('connected') and raw.get('subscribed') and
            peer.get('connected') and peer.get('subscribed') and other['fresh'] and not other['stalled']
            and all('last_activity_us' not in lane or now-max(activity(lane),(lane.get('session_started_us') or 0)/1e6)<=75
                    for lane in (raw,peer))
            and not recently_durable(other,key(feed),now,limit or 60))


def check_silent_quote(name, raw, own, other, old, now, limit, who, group, issues, choices):
    # 成交安靜期間仍繼續收訊。明確的訂閱失效或持續價量偏差才要求建立候選。
    if name!=FEED or not raw.get('connected') or not raw.get('subscribed'):
        return False
    reason = quiet_reason(raw,now,own['written'],limit)
    if not reason:
        return False
    covered = recently_durable(other,name,now,limit)
    if reason in QUIET and not covered:
        return True
    if reason in CHECKING and not covered:
        if reason in ('quote_unavailable','no_market_sample'):
            issues[who].append(f'{who}/{name}: {reason}')
        return True
    issues[who].append(f'{who}/{name}: {reason}' + (' (peer receiving)' if covered else ''))
    point = own['feeds'].get(name,{})
    point['streak'] = old.get('streak',0)+1 if covered and other['feeds'][name].get('progress') else 0
    failed = reason.startswith('subscription_') or reason in ('quote_mismatch','control_stale')
    if reason!='awaiting_disk' and (failed or point['streak']>=2) and not own['stalled']:
        choices.append((who,group,name,raw['session']))
    return True


def diagnose(config, groups, states, samples, prev, now):
    # 心跳、磁碟、雙邊靜默與單邊落後分開呈報；控制訊息無法滿足收訊條件。
    issues,choices = {who:[] for who in SLOTS},[]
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
                baseline = prev.get(who,{})
                old = baseline.get('feeds',{}).get(name,{}) if baseline.get('started') == own['started'] else {}
                limit = silence(config,feed)
                peer_raw = states[peer].get('feeds',{}).get(name,{})
                if check_silent_quote(name,raw,own,other,old,now,limit,who,group['id'],issues,choices):
                    continue
                quiet = joint_silence(feed,raw,peer_raw,other,now,limit)
                problem = reconnect_issue(raw,s,old,now,None if quiet else limit)
                if problem:
                    max_age = min(limit, RECONNECT_GRACE_SECONDS) if limit else RECONNECT_GRACE_SECONDS
                    covered = (peer_raw.get('connected') and peer_raw.get('subscribed')
                               and recently_durable(other, name, now, max_age))
                    elapsed = now - s['unconfirmed_since']
                    if raw and old and covered and 0 <= elapsed < RECONNECT_GRACE_SECONDS:
                        continue
                    issues[who].append(f'{who}/{name}: {problem}')
                    if covered and elapsed >= RECONNECT_GRACE_SECONDS and s.get('session') and not own['stalled']:
                        choices.append((who, group['id'], name, s['session']))
                    continue
                age = now-(raw.get('last_data_us') or raw.get('session_started_us') or 0)/1e6
                stuck = s.get('session')==old.get('session') and s.get('seq')==old.get('seq')
                ahead = stuck and age>=opts['repair_grace_seconds'] and p.get('progress') and other['fresh'] and not other['stalled']
                s['streak'] = old.get('streak',0)+1 if ahead else 0
                if s['streak']>=2 and not own['stalled']:
                    issues[who].append(f'{who}/{name}: peer receiving durable events while this feed is stalled')
                    choices.append((who,group['id'],name,s['session']))
                elif limit and age>limit and not quiet:
                    issues[who].append(f'{who}/{name}: market data stale')
                    if periodic(feed) and not own['stalled'] and not recently_durable(other,name,now,limit):
                        choices.insert(0,(who,group['id'],name,s['session']))
                elif limit is None and 'last_control_us' in raw and now-activity(raw)>60:
                    issues[who].append(f'{who}/{name}: sparse control overdue')
    return issues,choices


def durable_samples(value, state, since):
    # 篩掉試線前、尚未落盤及重複的身分，回傳可比對的原生樣本。
    return {token:strong for second,token,seq,strong in value.get('probe',())
            if second>=since and seq<=state.get('written',0)}


def candidate_ready(feed, cand, other, written, peer_written, opts, now, since):
    # 真實收訊與已落盤的原生身分分開核對，候選重連會重算驗證時間。
    born = max(since,(cand.get('session_started_us') or 0)/1e6)
    if (not cand.get('connected') or not cand.get('subscribed') or not cand.get('session') or
            now-born<opts['verify_seconds'] or not cand.get('chain_ok',True)):
        return False
    check = cand.get('quote_check',{})
    if check.get('session')==cand.get('session') and (
            check.get('listing') in ('missing','timeout','rejected') or check.get('rest')=='mismatch'):
        return False
    if feed['channel'] in SPARSE:
        return 0<=now-activity(cand)<=60
    if feed['channel'] in ('level2_batch','books','orderbook.50','orderbook.1'):
        if not 0<cand.get('probe_snapshot',0)<=written:
            return False
    recent = max(born,now-max(opts['verify_seconds'],2*opts['repair_grace_seconds']))
    active = (other.get('connected') and other.get('subscribed') and
              (other.get('last_data_us') or 0)>=recent*1e6)
    if (cand.get('last_data_us') or 0)<recent*1e6:
        # 安靜的商品也要有本會話真實行情落盤，單靠其他商品的 ACK 不可退舊線。
        if key(feed)==FEED:
            return not active and confirmed_quiet(cand,written,now,born)
        return (not active and not periodic(feed) and other.get('connected') and other.get('subscribed')
                and 0<=now-activity(cand)<=75 and 0<cand.get('first_delivery',0)<=written
                and (cand.get('first_data_us') or 0)>=born*1e6)
    a = durable_samples(cand,dict(written=written),recent)
    if not a:
        return False
    if not active:
        # 兩路失效時不等不存在的交集，深度仍需本次連續或重設證據。
        return len(a)>=opts['match_events'] and (not periodic(feed) or cand.get('chain_ok',False))
    b = durable_samples(other,dict(written=peer_written),recent)
    if any(a.values()) or any(b.values()):
        return sum(bool(a[t] and b.get(t)) for t in a)>=opts['match_events']
    return min(len(a),len(b))>=opts['match_events']


def verified(trial, group, states, samples, opts, now):
    # 只容許指定候選，對側失聯不能阻止恢復首條可用線。
    who = trial['worker']
    peer = 'B' if who=='A' else 'A'
    reply = states[who].get('lines',{}).get(group['id'],{})
    if reply.get('token')!=trial['token'] or not samples[who]['fresh'] or samples[who]['stalled']:
        return
    sessions = set()
    for feed in group['feeds']:
        name = key(feed)
        cand = reply['feeds'].get(name,{})
        other = states[peer].get('feeds',{}).get(name,{}) if samples[peer]['fresh'] and not samples[peer]['stalled'] else {}
        if not candidate_ready(feed,cand,other,states[who]['written'],states[peer].get('written',0),opts,now,trial['since']):
            return
        sessions.add(cand['session'])
    if len(sessions)==1:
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
        evidence = samples[who]['feeds'].get(trial['feed'],{})
        recovered = (raw.get('connected') and raw.get('subscribed') and
                     evidence.get('durable_us',0)>trial['since']*1e6)
        if completed or expired or recovered or not samples[who]['fresh'] or samples[who]['stalled']:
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


def covers_slot(groups, config, state, sample, now):
    # 整席重啟前核對每條 WS 訂閱。稀疏清算可以安靜，常態來源則須有近期持久行情。
    if (not sample['fresh'] or sample['stalled'] or state.get('draining') or state.get('started') != sample['started']
            or now - state.get('updated',0) > config['redundancy']['worker_timeout']):
        return False
    advancing = False
    for group in groups.values():
        for feed in group['feeds']:
            name = key(feed)
            raw = state.get('feeds',{}).get(name,{})
            measured = sample['feeds'].get(name, {})
            if (not raw.get('connected') or not raw.get('subscribed') or not raw.get('session')
                    or raw['session'] != measured.get('session')
                    or measured.get('durable',0) > state.get('written',0)):
                return False
            limit = silence(config, feed)
            if limit is None and 'last_control_us' in raw and now-activity(raw)>60:
                return False
            if limit and not recently_durable(sample, name, now, limit):
                if name!=FEED or not confirmed_quiet(raw,state['written'],now,(raw.get('session_started_us') or 0)/1e6):
                    return False
            advancing = advancing or measured.get('progress', False)
    return advancing


def heartbeat_repair(plan, slot, groups, config, states, samples, issues, now):
    # 只有另一席持續收訊落盤、該席連續失聯且無候選線，才要求自己的容器正常退出。
    peer = 'B' if slot=='A' else 'A'
    state = states[slot]
    opts = config['redundancy']
    generations = plan.get('restart_generation', {})
    if isinstance(generations, list):
        # 已保存的單筆操作也算在該席的重啟次數內。
        previous_slot, started = generations
        generations = {previous_slot: started}
    silent = bool(state) and not state.get('draining') and now-state.get('updated',now)>3*opts['worker_timeout']
    if silent and slot in generations and generations[slot] == state.get('started'):
        if now>=plan.get('cooldown_until',0):
            msg = f'{slot}: graceful restart unconfirmed; operator attention required'
            if msg not in issues[slot]:
                issues[slot].append(msg)
            plan['last_result'] = 'restart_unconfirmed'
        return
    if not silent or issues[peer] or plan.get('trial') or now<plan.get('cooldown_until',0):
        return
    if not covers_slot(groups, config, states[peer], samples[peer], now):
        return
    if restart_own(slot,state):
        generations[slot] = state['started']
        plan.update(restart_generation=generations,last_result='requested_graceful_restart',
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
            heartbeat_repair(plan,slot,groups,config,states,current,issues,now)
            publish(path,plan)
        return [msg for s in ((slot,) if slot else SLOTS) for msg in issues[s]]
