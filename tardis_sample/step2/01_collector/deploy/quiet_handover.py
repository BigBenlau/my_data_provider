"""稀疏成交沒有首筆時，以四席的實際觀察期和兩次獨立 REST 查證決定交接。"""
from contextlib import closing
from http.client import HTTPException
import time

from common import LOG
from ..ops.observations import activity
from ..runtime.network.rest_schedule import Schedule
from ..runtime.network.sparse_trade import latest, SYMBOLS
from ..runtime.state import publish, read
from ..storage.segments.cohorts import schedule_path


def identity(name, current, previous, now, timeout):
    # 限定兩席都沒有首筆；四席的會話、程序及舊席最後成交進度必須持續相同。
    stamp = []
    for role,states in (('new',current),('old',previous)):
        for slot in 'AB':
            state = states[slot]
            raw = state.get('feeds',{}).get(name,{})
            if (not raw.get('connected') or not raw.get('subscribed') or not raw.get('session')
                    or not 0<=now-state.get('updated',0)<=timeout or state.get('draining')
                    or not 0<=now-activity(raw)<=75 or not state.get('started')):
                return
            if role=='new':
                if raw.get('last_delivery') or raw.get('last_data_us') or not state.get('written'):
                    return
                if name.startswith('upbit/') and not 0<=now-raw.get('listed_at',0)<=75:
                    return
            stamp.append([state['started'],raw['session'],raw.get('last_delivery'),raw.get('last_data_us')])
    return stamp


def verify(schedule, market, stamp, before, now, since):
    # 至少十分鐘，頭尾都是同一筆且發生於接手前；過期或查證失敗一律不得放行。
    if any((row[3] or 0)>=since*1e6 for row in stamp[2:]):
        return {}
    if stamp!=before.get('identity'):
        before = {}
    if before and now-before['first_at']<600:
        return before
    if before.get('confirmed_at') and 0<=now-before['confirmed_at']<30:
        return before
    trade = latest(schedule,market)
    if trade['time_ms']>=since*1000:
        return {}
    if not before:
        return dict(identity=stamp,first_at=time.time(),first=trade)
    if trade!=before['first']:
        return {}
    return dict(before,confirmed_at=time.time(),last=trade)


def observe(root, old, cfg, manifest):
    # 每次 cron 最多向本交易所每個靜默成交市場查一次。只有兩次實際查證成功才留下可用證據。
    path = root/'_state/quiet-trades.json'
    prior = read(path)
    current = {s:read(root/'workers'/s/'health.json') for s in 'AB'}
    previous = {s:read(old/'workers'/s/'health.json') for s in 'AB'}
    found = {}
    for market in cfg['markets']:
        name = '/'.join((market,*SYMBOLS[market]))
        now = time.time()
        stamp = identity(name,current,previous,now,cfg['redundancy']['worker_timeout'])
        if not stamp:
            continue
        try:
            with closing(Schedule(schedule_path(root),cfg,manifest.get('archive_id'))) as schedule:
                result = verify(schedule,market,stamp,prior.get(name,{}),now,manifest['started_us']/1e6)
            if result:
                found[name] = result
        except (ValueError,TypeError,IndexError,KeyError,OSError,HTTPException,OverflowError) as exc:
            LOG.warning('event=quiet_trade_unverified feed=%s reason=%s',name,exc)
    if found!=prior:
        publish(path,found)
    return found


def confirmed(root, old, cfg, states, now):
    # 在停止舊席前重讀兩邊的心跳，不依賴較早一次 cron 的通過結果。
    prior = read(root/'_state/quiet-trades.json')
    if not prior:
        return set()
    fresh = {s:read(root/'workers'/s/'health.json') for s in 'AB'}
    previous = {s:read(old/'workers'/s/'health.json') for s in 'AB'}
    allowed = set()
    for market in cfg['markets']:
        name = '/'.join((market,*SYMBOLS[market]))
        proof = prior.get(name,{})
        end = proof.get('confirmed_at',0)
        if (0<=now-end<=30 and end-proof.get('first_at',end)>=600 and proof.get('first')
                and proof['first']==proof.get('last') and proof.get('identity')
                and all(identity(name,rows,previous,now,cfg['redundancy']['worker_timeout'])==proof['identity']
                        for rows in (states,fresh))):
            allowed.add(name)
    return allowed
