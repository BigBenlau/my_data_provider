"""共用來源觀測與原因碼，獨立於健康呈現、換線動作及換批准入。"""
from ..runtime.network.transport import adapter, key
from ..runtime.network.quiet_quote import probe_feed, quiet_reason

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
    if key(feed)==probe_feed(cfg):
        reason = quiet_reason(raw,now,state.get('written',0),limit)
        if reason:
            return reason
    last = max(activity(raw),(raw.get('last_data_us') or 0)/1e6,(raw.get('session_started_us') or 0)/1e6)
    if 'last_activity_us' in raw and not periodic(feed) and now-last>75:
        return 'control_stale'
    if not 0<raw.get('durable',0)<=state.get('written',0):
        return 'awaiting_disk' if raw.get('last_delivery') else 'silent'
    if not 0<=now-raw.get('durable_us',0)/1e6<=limit:
        if (raw.get('last_delivery',0)>state.get('written',0)
                and 0<=now-(raw.get('last_data_us') or 0)/1e6<=limit):
            return 'awaiting_disk'
        if raw.get('durable_us',0) and now-state.get('updated',0)>cfg['redundancy']['heartbeat_seconds']+1:
            return 'sample_late'
        return 'silent'
    return 'healthy'
