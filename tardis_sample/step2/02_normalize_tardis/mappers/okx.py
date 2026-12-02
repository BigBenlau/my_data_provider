#!/usr/bin/env python3
"""將 OKX V5 的現有公開來源轉成 okex 與 okex-swap 的 Tardis CSV。"""
from common import dec
from ..normalization import invalid_payload
from ..market_mapping import NativeMapper, OrderBook, SPOT, best_row, milliseconds


class Mapper(NativeMapper):
    family = 'okx'
    types = {'okex': SPOT, 'okex-swap': (*SPOT, 'derivative_ticker', 'liquidations')}
    ticker_channels = ('tickers', 'mark-price', 'open-interest', 'funding-rate', 'index-tickers')
    limitations = ('舊 trades 批次保留原有聚合粒度。OKX 公開清算為交易所抽樣推送，缺少可靠事件 ID。',)

    def map_message(self, key, record, obj):
        # OKX 每個陣列元素都有自己的事件時間，合約成交量保留原生張數。
        # 依 trades、bbo-tbt、books 或永續 ticker 來源，逐項產生對應 CSV 的候選列。
        market, symbol, channel = key
        for item in obj['data']:
            if channel == 'index-tickers' and market == 'okex-swap':
                if item['instId'] == symbol.removesuffix('-SWAP'):
                    price = dec(item['idxPx'])
                    if price > 0:
                        self.channels[key] = price
                continue
            if item.get('instId', symbol) != symbol:
                raise ValueError('unexpected instrument')
            if channel in ('trades', 'trades-all'):
                side = 'buy' if item['side'] == 'buy' else 'sell'
                yield 'trades', self.trade(key, item['tradeId'], item['px'], item['sz'], side, milliseconds(item['ts']))
            elif channel == 'bbo-tbt':
                bid = self.first_level(item.get('bids', []))
                ask = self.first_level(item.get('asks', []))
                yield 'book_ticker', best_row(milliseconds(item['ts']), bid, ask)
            elif channel == 'books':
                yield 'quotes', self.depth(key, obj['action'], item)
            elif market == 'okex-swap' and channel == 'liquidation-orders':
                if not record.get('initial_channel_message'):
                    for index, detail in enumerate(item['details']):
                        try:
                            if detail['side'] not in ('sell', 'buy'):
                                raise ValueError('invalid liquidation side')
                            yield 'liquidations', dict(id=None, side=detail['side'],
                                price=dec(detail['bkPx']), amount=dec(detail['sz']), timestamp=milliseconds(detail['ts']))
                        except (TypeError, KeyError, ValueError) as exc:
                            invalid_payload(self, record, exc, index)
            elif market == 'okex-swap' and channel in self.ticker_channels:
                yield 'derivative_ticker', self.derivative(key, item, record['local_timestamp'])

    @staticmethod
    def first_level(levels):
        # bbo-tbt 可只帶一側，缺側輸出空值。
        # 有報價時取第一檔的價格和數量並轉成 Decimal，其餘檔位不影響原生一檔。
        return (dec(levels[0][0]), dec(levels[0][1])) if levels else (None, None)

    def depth(self, key, action, item):
        # 用 prevSeqId 接合，原生序號可在維護時倒退，接得上前序仍是有效更新。
        if action not in ('snapshot', 'update'):
            raise ValueError('invalid book action')
        snapshot = action == 'snapshot'
        ts = milliseconds(item['ts'])
        if not ts:
            return None
        state = self.channels.setdefault(key, {})
        if 'book' not in state:
            state['book'] = OrderBook()
        book = state['book']
        sequence = int(item['seqId'])
        if not snapshot and not book.ready:
            self.issues['depth_before_snapshot'] += 1
            return None
        if snapshot and (ts < state.get('gap_timestamp', ts) or (book.ready and ts < book.timestamp)):
            return None
        if not snapshot:
            previous = int(item['prevSeqId'])
            if sequence == book.sequence and (previous != sequence or not (item['bids'] or item['asks'])):
                return None
            # 確認缺口後清掉該簿，等待時間足以覆蓋缺口的新快照才恢復報價。
            if previous != book.sequence:
                if ts < book.timestamp or (ts == book.timestamp and previous < sequence < book.sequence):
                    return None
                self.issues['sequence_gap'] += 1
                # 遲到的舊快照不能填補發生在它之後的斷層。
                self.channels[key] = {'gap_timestamp': ts}
                return None
        row = book.apply(snapshot, item['bids'], item['asks'], ts, sequence)
        return self.changed_quote(state, row)

    def derivative(self, key, item, local):
        # 永續標記價、未平倉量及最新價只採正值，資金費率零值有效。
        # 各來源只更新自己提供的欄位，再交給商品層級的 ticker 狀態合併。
        channel = key[2]
        if channel == 'funding-rate':
            updates = {}
            for field, target in (('fundingRate', 'funding_rate'), ('nextFundingRate', 'predicted_funding_rate')):
                if item.get(field) not in (None, ''):
                    updates[target] = dec(item[field])
            if item.get('fundingTime') not in (None, ''):
                updates['funding_timestamp'] = milliseconds(item['fundingTime'])
        else:
            source, target = {'tickers': ('last', 'last_price'), 'open-interest': ('oi', 'open_interest'),
                              'mark-price': ('markPx', 'mark_price')}[channel]
            if item.get(source) in (None, '') or dec(item[source]) <= 0:
                return None
            updates = {target: dec(item[source])}
        index_price = self.channels.get((*key[:2], 'index-tickers'))
        if index_price is not None:
            updates['index_price'] = index_price
        state = self.tickers.setdefault(key[:2],{})
        previous = state.get('timestamp',local)
        has_time = item.get('ts') not in (None,'')
        ts = milliseconds(item['ts']) if has_time else previous
        if has_time and ts>=previous or has_time and 'timestamp' not in state:
            state['receive_time_fallback'] = False
        elif 'timestamp' not in state:
            state['receive_time_fallback'] = True
        return self.ticker(key, ts, updates)
