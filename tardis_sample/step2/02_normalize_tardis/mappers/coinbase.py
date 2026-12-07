#!/usr/bin/env python3
"""將 Coinbase Exchange 的 matches、level2_batch 與 ticker 轉為 Tardis CSV。"""
from collections import OrderedDict
from datetime import datetime, timezone
import re
import json
from common import dec
from ..market_mapping import NativeMapper, OrderBook, SPOT, best_row

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def iso_time(value):
    # 保留六位微秒，以整數時間差換算 epoch，並相容 Python 3.10。
    # 不足六位的小數秒右補零，超過六位截短；無時區的時間會報錯。
    if value is None:
        return None
    value = re.sub(r'\.(\d+)', lambda m: '.' + m[1][:6].ljust(6, '0'), value)
    stamp = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if stamp.tzinfo is None:
        raise ValueError('timestamp without timezone')
    delta = stamp - EPOCH
    return (delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds


class Mapper(NativeMapper):
    family = 'coinbase'
    types = {'coinbase': SPOT}
    limitations = ('level2_batch 無連續序號，按來源 session 重建，無法證明兩次報價之間沒有漏訊。',)

    def reset(self):
        # 同一重播資料庫可處理多批，硬邊界必須同步清除已換出的來源簿。
        super().reset()
        self.db.execute('CREATE TEMP TABLE IF NOT EXISTS coinbase_books('
                        'market,symbol,channel,source,payload,PRIMARY KEY(market,symbol,channel,source)) WITHOUT ROWID')
        self.db.execute('DELETE FROM coinbase_books')

    def invalidate(self, key):
        # 壞行情及來源缺口只清除此商品，避免其他商品丟失暖機狀態。
        super().invalidate(key)
        if key[2]=='level2_batch':
            self.db.execute('DELETE FROM coinbase_books WHERE market=? AND symbol=? AND channel=?',key)

    def source_book(self, key, source, snapshot=False):
        # PendingBooks 與實際更新共用同一 LRU，讀回時按十進位原值重建價位索引。
        books = self.channels.setdefault(key, {}).setdefault('sources', OrderedDict())
        source = source or ''
        if source in books:
            books.move_to_end(source)
            return books[source]
        where = ' WHERE market=? AND symbol=? AND channel=? AND source=?'
        row = self.db.execute('SELECT payload FROM coinbase_books'+where, (*key,source)).fetchone()
        if not row and not snapshot:
            return None
        book = OrderBook()
        if row:
            if not snapshot:
                bids,asks,stamp,seq,ready,last = json.loads(row[0])
                book.apply(True,bids,asks,stamp,seq)
                book.ready,book.last_update_time = ready,last
            self.db.execute('DELETE FROM coinbase_books'+where, (*key,source))
        if len(books) >= 6:
            name,old = books.popitem(last=False)
            levels = [[[str(p),str(q)] for p,q in side.values.items()] for side in (old.bids,old.asks)]
            payload = json.dumps([*levels,old.timestamp,old.sequence,old.ready,old.last_update_time],separators=(',',':'))
            self.db.execute('INSERT INTO coinbase_books VALUES(?,?,?,?,?)',(*key,name,payload))
        books[source] = book
        return book

    def map_message(self, key, record, obj):
        # last_match 是訂閱初始通知，上游只把 match 當作新成交。
        kind = obj['type']
        if kind == 'last_match':
            return
        ts = iso_time(obj.get('time'))
        # match.side 是 maker 方向，成交列取其反向；原生 ticker 則直接提供一檔。
        if kind == 'match':
            if ts is None:
                raise ValueError('missing trade timestamp')
            side = 'buy' if obj['side'] == 'sell' else 'sell'
            yield 'trades', self.trade(key, obj['trade_id'], obj['price'], obj['size'], side, ts)
        elif kind == 'ticker':
            fields = ('best_bid', 'best_bid_size', 'best_ask', 'best_ask_size')
            bid, bq, ask, aq = (dec(obj[k]) if k in obj else None for k in fields)
            if record.get('merged') and obj.get('sequence') is not None and ts is not None and ts >= 0:
                identity = (obj['sequence'], ts, bid, bq, ask, aq)
                if self.seen_ticker_variant(key, record, identity):
                    return
            timestamp = record['local_timestamp'] if ts is None or ts < 0 else ts
            yield 'book_ticker', dict(best_row(timestamp,(bid,bq),(ask,aq)),receive_time_fallback=ts is None or ts<0)
        elif kind in ('snapshot', 'l2update'):
            row = self.depth(key, record, obj, ts)
            if row is not None and kind=='snapshot' and (ts is None or ts<0):
                row['receive_time_fallback'] = True
            yield 'quotes', row

    def seen_ticker_variant(self, key, record, identity):
        # 僅消除 supervisor 已識別的滾動統計變體，並要求此商品在本次重播已產生相同原生序號、時間與一檔。
        if key not in self.channels:
            self.channels[key] = OrderedDict()
        recent = self.channels[key]
        if identity in recent:
            recent.move_to_end(identity)
            if record.get('conflict_category') == 'rolling_statistics_variant':
                self.issues['duplicate_coinbase_ticker_variants'] += 1
                return True
        recent[identity] = None
        # 只記近期 4096 個身分。跨 session、缺口及極遲到副本保守保留。
        if len(recent) > 4096:
            recent.popitem(last=False)
        return False

    def depth(self, key, record, obj, ts):
        # 各條 level2_batch 可有不同批次邊界，各自從快照建簿，不能混套兩路增量。
        state = self.channels.setdefault(key, {})
        source = record.get('source_session') or record.get('session') or ''
        snapshot = obj['type'] == 'snapshot'
        book = self.source_book(key, source, snapshot)
        if book is None:
            self.issues['depth_before_snapshot'] += 1
            return None
        if snapshot:
            bid, ask = self.snapshot_levels(obj['bids']), self.snapshot_levels(obj['asks'])
            ts = record['local_timestamp'] if ts is None or ts < 0 else ts
            book.last_update_time = None
        else:
            bid = [(p, q) for side, p, q in obj['changes'] if side == 'buy']
            ask = [(p, q) for side, p, q in obj['changes'] if side == 'sell']
            if ts is None or ts < 0:
                ts = book.last_update_time
                if ts is None:
                    return None
            if book.last_update_time is not None and ts < book.last_update_time:
                return None
            book.last_update_time = ts
        row = book.apply(snapshot, bid, ask, ts, record.get("seq"))
        # 跨路只發布時間往前的簿；同時間保留已選來源自身的連續更新。
        if ts < state.get('timestamp', ts) or (ts == state.get('timestamp') and source != state['source']):
            return None
        state.update(timestamp=ts, source=source)
        return self.changed_quote(state, row)

    @staticmethod
    def snapshot_levels(levels):
        # 上游略過快照內負數或非數值的數量。
        # 回傳可套用的價量對，讓單一無效數量不致使整份快照失效。
        result = []
        for price, size in levels:
            try:
                amount = dec(size)
            except ValueError:
                continue
            if amount >= 0:
                result.append((price, amount))
        return result
