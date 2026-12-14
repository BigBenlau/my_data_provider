"""交接只採用現役連線的行情證據。整席重啟仍由獨立探針作更嚴格的判定。"""
import time

from ..ops.observations import seat_reason
from ..ops.ws_health import RECONNECT_GRACE_SECONDS, SLOTS, activity, periodic, snapshot
from ..runtime.network.transport import key
from ..runtime.network.quiet_quote import probe_feed
from ..runtime.redundancy import configured_feeds
from ..runtime.state import read


def observations(root, opts):
    # 封段與心跳各自原子發布。跨分鐘時只等一次心跳，兩席共用同一等待期。
    workers = root/'workers'
    marks = {s:read(workers/s/'sealed.json') for s in SLOTS}
    states = {s:read(workers/s/'health.json') for s in SLOTS}
    if any(states[s] and marks[s].get('last',0)>states[s].get('written',0)
           and 0<=marks[s].get('boundary',0)-states[s].get('updated',0)<=opts['worker_timeout'] for s in SLOTS):
        time.sleep(opts['heartbeat_seconds']+.1)
        marks = {s:read(workers/s/'sealed.json') for s in SLOTS}
        states = {s:read(workers/s/'health.json') for s in SLOTS}
    return marks,states


def seat_issue(slot, state, mark, manifest, sample, prev):
    # 兩席都要有正確身分、封段及可核對的同一程序前後兩次觀測。
    from common.contracts import cohort_id
    if manifest.get('cohort_id') and (cohort_id(mark)!=cohort_id(manifest) or cohort_id(state)!=cohort_id(manifest)):
        return f'{slot}: unexpected worker cohort'
    if (mark.get('run_id')!=manifest['run_id'] or mark.get('worker')!=slot or mark.get('stopped') is not False
            or mark.get('last',0)<=0 or state.get('worker')!=slot or state.get('identity')!=manifest['identity']):
        return f'{slot}: waiting for current worker and sealed data'
    if state.get('written',0)<mark['last']:
        return f"{slot}: heartbeat written={state.get('written',0)} behind sealed={mark['last']}"
    if not sample['fresh'] or sample['stalled']:
        return f'{slot}: stale heartbeat, draining or stalled spool'
    if not state.get('started') or prev.get('started')!=state['started'] or prev.get('written',0)>state['written']:
        return f'{slot}: awaiting recent WS sample from this process'
    return None


def evidence(config, feed, state, measured, now):
    # 訂閱、心跳、REST 及其他商品不能代替本商品已落盤的行情。
    name = key(feed)
    raw = state.get('feeds',{}).get(name,{})
    if state.get('depth',{}).get(name,{}).get('status') in ('checking','unconfirmed'):
        return 'depth_unconfirmed'
    if feed['channel']=='books' and 'depth_snapshot' in raw:
        if not 0<raw['depth_snapshot']<raw.get('depth_join',0)<=state['written']:
            return 'awaiting_snapshot_join'
    if not raw.get('session') or raw['session']!=measured.get('session'):
        return 'unconfirmed'
    # 沿用 status 的時效與控制訊息檢查，舊版心跳以同會話探針補齊落盤收據。
    received = measured.get('durable_us',0)
    lane = dict(raw,durable=measured.get('durable',0),durable_us=received)
    reason = seat_reason(config,dict(state,feeds={name:lane}),feed,now)
    if reason=='quiet':
        return 'control'
    proven_quiet = name==probe_feed(config) and reason in ('listed_quiet','verified_quiet')
    if not proven_quiet and reason not in ('healthy','silent'):
        return reason
    if not 0<lane['durable']<=state['written']:
        return 'awaiting_disk'
    if received<=0 or received<(raw.get('session_started_us') or 0) or received>now*1e6:
        return 'invalid_time'
    if proven_quiet:
        return 'quiet'
    if reason=='silent' and not periodic(feed) and 0<=now-activity(raw)<=75:
        return 'quiet'
    return reason


def recent_gap(slot, name, state, prev, measured, now):
    # 寬限從已知的單席異常起點算，反覆重連、反覆跑 cron 都不能重置計時。
    coverage = state.get('coverage',{}).get(name,{})
    before = prev.get('feeds',{}).get(name,{})
    since = before.get('unconfirmed_since')
    if coverage.get('status')=='degraded' and coverage.get('seats',{}).get(slot) not in (None,'healthy','quiet'):
        start = coverage.get('since')
        if start:
            since = min(start,since) if since else start
    if since is None:
        # 舊席位沒有覆蓋狀態時，最近一次已落盤行情只能證明異常時間的上限。
        since = max(measured.get('durable_us',0),before.get('durable_us',0))/1e6
    return state['started']<=since<=now and now-since<RECONNECT_GRACE_SECONDS


def progressing(name, measured, previous, now):
    # 獨立探針可能剛讀過同一份心跳。僅接受當前會話仍可核實的那次前進紀錄。
    if not 0<=now-measured['durable_us']/1e6<=60:
        return False
    prev = previous.get('feeds',{}).get(name,{})
    return measured.get('progress') or (
        previous.get('fresh') and not previous.get('stalled') and
        prev.get('progress') and prev.get('session')==measured['session']
        and 0<prev.get('durable',0)<=measured['durable'])


def coverage_issues(config, states, samples, previous, now, confirmed=()):
    # 每路至少一席有效。正常雙邊靜默仍須各自有過本會話行情；稀疏清算依訂閱與心跳。
    issues, advancing = [],set()
    for feed in configured_feeds(config):
        name = key(feed)
        reasons = {}
        for slot in SLOTS:
            point = samples[slot]['feeds'].get(name,{})
            reasons[slot] = evidence(config,feed,states[slot],point,now)
            if reasons[slot]=='healthy' and progressing(name,point,previous[slot],now):
                advancing.add(slot)
        good = [s for s in SLOTS if reasons[s] in ('healthy','control')]
        if 'depth_unconfirmed' in reasons.values():
            issues.append(f'{name}: waiting for depth recovery evidence')
            continue
        if name in confirmed and set(reasons.values())=={'awaiting_disk'}:
            continue
        if not good and set(reasons.values())!={'quiet'}:
            issues.append(f"A/B/{name}: missing WS coverage (A={reasons['A']}, B={reasons['B']})")
        elif len(good)==1:
            s = 'B' if good[0]=='A' else 'A'
            if not recent_gap(s,name,states[s],previous[s],samples[s]['feeds'].get(name,{}),now):
                issues.append(f'{s}/{name}: WS {reasons[s]} ({RECONNECT_GRACE_SECONDS}s grace expired or gap age unknown)')
    issues.extend(f'{s}: no recent durable WS progress' for s in SLOTS if s not in advancing)
    return issues


def worker_issues(root, config, manifest, now=None, old=None):
    # 先驗兩席，才比較同一批現役來源。先前快照只能證明進度，不能覆蓋現在的共同失聯。
    opts = config['redundancy']
    plan = read(root/'_state/ws-health.json')
    marks,states = observations(root,opts)
    now = time.time() if now is None else now
    if not 0<=now-plan.get('checked',0)<=60:
        return ['waiting for recent WS health samples']
    previous = plan.get('samples',{})
    samples,issues = {},[]
    for slot in SLOTS:
        prev = previous.get(slot,{})
        samples[slot] = snapshot(states[slot],prev,now,opts)
        problem = seat_issue(slot,states[slot],marks[slot],manifest,samples[slot],prev)
        if problem:
            issues.append(problem)
    from .quiet_handover import confirmed
    quiet = confirmed(root,old,config,states,now) if old and not issues else set()
    return issues or coverage_issues(config,states,samples,previous,now,quiet)
