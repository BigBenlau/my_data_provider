"""OKX 現貨及永續的逐筆成交、深度、BBO、清算與衍生品 ticker 來源。"""
from decimal import Decimal
import time
from common.okx import classify
from ..runtime.network.transport import BaseCollector, decode_frame

class Collector(BaseCollector):
    """交易所專屬的來源與協議實作；傳輸、落盤與日誌沿用 BaseCollector。"""
    market_wide_channels = ('liquidation-orders',)
    optional_channels = market_wide_channels
    publication_fields = {'ts'}
    batch_field = 'data'

    application_heartbeat = 'ping'
    text_heartbeat_replies = ('pong', b'pong')
    # 僅列出具可靠原生事件身分的來源；身分不等於連續性保證。
    replica_strong_channels = ('trades-all', 'books', 'bbo-tbt')
    continuity_channels = {'books': 'prevSeqId/seqId with reset'}
    replica_silence_seconds = {'books': 65}
    handshake_limits = (450, 2)
    idle_seconds = 20
    connection_limits = ((1, 2),)
    @staticmethod
    def default_symbols(market):
        # 回傳該市場的原生商品代碼，避免把另一交易所的代碼直接套入。
        # 現貨與永續共用基礎幣清單，永續商品代碼額外包含 -SWAP。
        return [s + '-USDT' + ('-SWAP' if market == 'okex-swap' else '') for s in ('BTC', 'ETH', 'SOL')]
    @staticmethod
    def channels(market):
        # 列出該市場的原生來源；現貨與衍生品清單明確分開。
        # 永續另收組成衍生品行情的五種來源，以及按合約種類推送的清算。
        derivatives = ['tickers', 'mark-price', 'funding-rate', 'open-interest', 'index-tickers', 'liquidation-orders']
        return ['trades-all', 'books', 'bbo-tbt'] + (derivatives if market == 'okex-swap' else [])

    @classmethod
    def feeds(cls, config, market):
        # 逐筆成交在 business 端點，其餘目標頻道使用 public。
        feeds = super().feeds(config, market)
        for feed in feeds:
            if feed['channel'] == 'trades-all':
                feed['urls'] = [url.replace('/public', '/business') for url in feed['urls']]
        return feeds
    @staticmethod
    def endpoints(market):
        # 依市場回傳可用的原生 WebSocket 路由。
        # 回傳一般和 8443 連接埠的公開端點，供連線重試選擇。
        return ['wss://ws.okx.com/ws/v5/public', 'wss://ws.okx.com:8443/ws/v5/public']
    classify = staticmethod(classify)

    @staticmethod
    def replica_subscription(feeds):
        # 每個 arg 保留自己的市場商品代碼，ACK 也逐 arg 核對。
        # 清算按 instType 訂閱，指數價使用標的代碼，其餘使用商品代碼。
        channel = feeds[0]['channel']
        if channel == 'liquidation-orders':
            return {'op': 'subscribe', 'args': [{'channel': channel, 'instType': 'SWAP'}]}
        args = [{'channel': channel, 'instId': f['symbol'].removesuffix('-SWAP') if channel == 'index-tickers'
                 else f['symbol']} for f in feeds]
        return {'op': 'subscribe', 'args': args}

    @staticmethod
    def market_frames(raw, symbols, state, session):
        # OKX 按合約種類推送清算，先挑出指定商品；多商品封包按商品拆分且保留十進位精度。
        from ..storage.raw import json_text
        obj = decode_frame(raw, parse_float=Decimal)
        if not isinstance(obj, dict) or obj.get('arg', {}).get('channel') != 'liquidation-orders' or 'data' not in obj:
            yield raw, False, obj
            return
        # 有效的市場級傳輸可證明存活；未選商品不計入任何一席的行情或交付。
        if obj['arg'].get('instType')=='SWAP' and obj.get('data') and 'stats' in state:
            stamp = time.time_ns()//1000
            for value in state['stats'].values():
                value['last_activity_us'] = stamp
        initial = state.get('liquidation_session') != session
        state['liquidation_session'] = session
        selected = {}
        for item in obj['data']:
            if item['instId'] in symbols:
                selected.setdefault(item['instId'], []).append(item)
        for items in selected.values():
            message = dict(obj,data=items)
            yield (raw if len(items)==len(obj['data']) else json_text(message)),initial,message

    @staticmethod
    def replica_symbol(obj, channel):
        # 按 arg 路由，文字 pong 由共用傳輸先行處理。
        # 群組內多個商品共用連線，透過 arg.instId 找回目標 feed。
        if not isinstance(obj, dict):
            return None
        arg = obj.get('arg', {})
        if arg.get('channel') == 'liquidation-orders' and obj.get('data'):
            return obj['data'][0]['instId']
        instrument = arg.get('instId')
        if channel == 'index-tickers' and instrument:
            return instrument + '-SWAP'
        return instrument

    @staticmethod
    def replica_identity(channel, data, envelope):
        # seqId 可以重置，時間及 action 納入身分；保留 prevSeqId 銜接證據。
        # 保留深度更新的前序資訊，讓相同 seqId 在不同上下文仍可區分。
        from ..runtime.replicas.replica_protocol import stream_marker
        if channel in ('trades', 'trades-all'): return ('trade', data['tradeId']), True, None, False
        snapshot = envelope.get('action') == 'snapshot'
        if 'seqId' in data:
            reset = snapshot or int(data['seqId']) < int(data.get('prevSeqId', -1))
            marker = stream_marker(channel, data['seqId'], data.get('prevSeqId'), reset=reset)
            return (envelope.get('action'), data['seqId'], data.get('ts')), True, marker, snapshot
        return (channel, data.get('ts'), data.get('fundingTime')), False, None, snapshot
