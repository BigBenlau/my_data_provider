"""只記錄斷點證據。兩側有收訊、長時間安靜及深度前序不合是不同情況。"""
from collections import Counter
from decimal import Decimal

from common import dec, encode
from common.protocol import ADAPTERS, classify, decode


def init_trades(db):
    # 僅暫存 OKX 成交比對欄位，跨檔去除完全一致的副本，結束後整庫釋放。
    db.executescript("""
        PRAGMA cache_size=-16384;
        CREATE TABLE trades(kind,feed,id,n,ts,side,px,sz,origin,
            PRIMARY KEY(kind,feed,id,n,ts,side,px,sz,origin)) WITHOUT ROWID;
    """)


def add_trade(db, name, channel, item):
    # 舊 trades 的 tradeId 是聚合末筆。缺少 count 時不假設是單筆。
    count = int(item.get('count') or 0) if channel == 'trades' else 1
    tid = int(item['tradeId'])
    price, amount = dec(item['px']), dec(item['sz'])
    if count < 0 or tid < 0 or count > tid+1 or item['side'] not in ('buy', 'sell') or price<=0 or amount<=0:
        raise ValueError('invalid OKX trade range or side')
    db.execute('INSERT OR IGNORE INTO trades VALUES(?,?,?,?,?,?,?,?,?)',
               (channel, name.rsplit('/', 1)[0], tid, count, int(item['ts']), item['side'],
                encode(price), encode(amount), str(item.get('source', ''))))


def compare(db, feed, tid, count, stamp, side, price, size, origin):
    # 同一市場和商品的 ID 範圍、時間、方向、價格、精確總量必須相符，才有可替換證據。
    if not count:
        return 'unknown_count'
    sql = "SELECT id,ts,side,px,sz,origin FROM trades WHERE kind='trades-all' AND feed=? AND id BETWEEN ? AND ? ORDER BY id"
    target = Decimal(size)
    unit = min(0, target.as_tuple().exponent)
    expected = int(size.replace('.', ''))
    previous, found, mismatch, total = None, 0, False, 0
    for key, ts, direction, px, sz, source in db.execute(sql, (feed, tid-count+1, tid)):
        if key == previous:
            return 'conflicting_details'
        previous, found = key, found+1
        mismatch |= (ts, direction, px, source) != (stamp, side, price, origin)
        # 總和使用整數共同小數位，避免 Decimal 預設精度把兩個不同總量四捨五入為相同。
        places = min(0, Decimal(sz).as_tuple().exponent)
        if places < unit:
            total, expected, unit = total*10**(unit-places), expected*10**(unit-places), places
        total += int(sz.replace('.', ''))*10**(places-unit)
    if not found:
        return 'no_details_observed'
    if found < count:
        return 'partial_details'
    if mismatch or total != expected:
        return 'content_mismatch'
    return 'matched_aggregate' if count > 1 else 'matched_single'


def trade_report(db):
    # 僅比對已讀到的雙側資料；未遇到對手筆不能當作漏收。只列有限個原生 ID 範例。
    result = {}
    for channel, feed, count in db.execute('SELECT kind,feed,count(*) FROM trades GROUP BY kind,feed'):
        result.setdefault(feed, dict(outcomes=Counter(), examples={}))[channel] = count
    query = "SELECT feed,id,n,ts,side,px,sz,origin FROM trades WHERE kind='trades'"
    for row in db.execute(query):
        feed, tid, count, stamp = row[:4]
        record = result[feed]
        outcome = compare(db, *row)
        record['outcomes'][outcome] += 1
        if count > 1:
            record['multi_match_rows'] = record.get('multi_match_rows', 0)+1
        record['examples'].setdefault(outcome, dict(trade_id=tid, count=count, ts_ms=stamp))
    return result


def chain(feed, market, channel, obj, data, stamp):
    # 只標示相鄰更新需回查的前序。重送、遲到與快照重置，仍需結合其他來源判斷。
    previous = feed.get('last_update')
    if channel == 'books' and market in ('okex', 'okex-swap'):
        current = int(data['seqId'])
        snapshot = obj['action'] == 'snapshot'
        link = None if snapshot else int(data['prevSeqId'])
        linked = snapshot or previous is None or previous in (link, current)
    elif market in ('binance', 'binance-futures') and channel.startswith('depth@'):
        current, first = int(data['u']), int(data['U'])
        link = int(data['pu']) if market == 'binance-futures' else first
        if previous is not None and current <= previous:
            return
        linked = previous is None or (previous == link if market == 'binance-futures' else first <= previous+1 <= current)
    else:
        return
    if not linked:
        feed['chain_alerts'] = feed.get('chain_alerts', 0)+1
        feed.setdefault('first_chain_alert', dict(received_us=stamp, previous=previous, link=link, current=current))
    feed.setdefault('first_update', current)
    feed['last_update'] = current


def observe(section, family, row, db):
    # 訂閱回覆、心跳及控制事件不提供行情覆蓋。市場不符、無效商品及錯誤時間另報。
    if row['kind'] == 'event':
        return
    market, symbol, channel = row['exchange'], row['symbol'], row['channel']
    stamp = row['local_timestamp']
    if ADAPTERS.get(market) != family or not symbol or type(stamp) is not int or stamp <= 0:
        raise ValueError('invalid source or receive time')
    name = '/'.join((market, symbol, channel))
    obj = decode(row) if row['raw'] != 'pong' else 'pong'
    if channel in ('depthSnapshot', 'openInterest') and family == 'binance':
        if not isinstance(obj, dict) or ('lastUpdateId' if channel == 'depthSnapshot' else 'openInterest') not in obj:
            raise ValueError('invalid Binance REST response')
        data = obj
    else:
        kind, data = classify(row, obj)
        if kind == 'control' and family == 'okx' and isinstance(obj, dict) and obj.get('data'):
            raise ValueError(f'OKX payload does not match {name}')
        if kind in ('ack', 'control'):
            return
        if kind != 'data':
            raise ValueError(f'unclassified market message on {name}')
    feed = section['feeds'].get(name)
    if not feed:
        feed = section['feeds'][name] = dict(first_us=stamp, last_us=stamp, messages=0)
    feed['messages'] += 1
    if stamp-feed['last_us'] > feed.get('max_silence_us', 0):
        feed.update(max_silence_us=stamp-feed['last_us'], silence_start_us=feed['last_us'])
    feed['first_us'] = min(feed['first_us'], stamp)
    feed['last_us'] = max(feed['last_us'], stamp)
    if family == 'okx':
        for value in obj['data']:
            expected = symbol.removesuffix('-SWAP') if channel == 'index-tickers' else symbol
            if value.get('instId', expected) != expected:
                raise ValueError('OKX instrument mismatch')
            if channel in ('trades', 'trades-all'):
                add_trade(db, name, channel, value)
            elif channel == 'books':
                chain(feed, market, channel, obj, value, stamp)
    elif family == 'binance':
        chain(feed, market, channel, obj, data, stamp)
