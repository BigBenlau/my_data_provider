"""Upbit 韓國市場協議：KRW 商品代碼、binary JSON 與沒有訂閱 ACK 的接入方式。"""
import uuid
from common.upbit import classify
from ..runtime.network.transport import BaseCollector

class Collector(BaseCollector):
    """交易所專屬的來源與協議實作；傳輸、落盤與日誌沿用 BaseCollector。"""
    publication_fields = {'timestamp'}
    probe_channels = ('trade',)

    requires_ack = False
    # 僅列出具可靠原生事件身分的來源；身分不等於連續性保證。
    replica_strong_channels = ('trade',)
    continuity_channels = {}
    replica_silence_seconds = {}
    # 平攤同一出口的握手，避免同時建立多條新線。
    connection_spacing = .35
    handshake_limits = (300, 3)
    idle_seconds = 60
    connection_limits = ((1, 4),)
    @staticmethod
    def ws_asset(symbol):
        # Upbit 使用報價幣在前的代碼，BTC-SOL 的基礎資產是 SOL。
        # 分隔線右側是基礎幣，用於把不同報價幣的同一資產分到正確群組。
        return symbol.partition('-')[2]

    @staticmethod
    def default_symbols(market): 
        # 回傳該市場的原生商品代碼，避免把另一交易所的代碼直接套入。
        # 預設產生以韓元報價的 BTC、ETH 與 SOL 三個市場。
        return ['KRW-' + s for s in ('BTC', 'ETH', 'SOL')]
    @staticmethod
    def channels(market): 
        # 列出該市場的原生來源；現貨與衍生品清單明確分開。
        # 成交與訂單簿各自訂閱和寫入，後續正規化可各讀其來源。
        return ['trade', 'orderbook']
    @staticmethod
    def endpoints(market):
        # 依市場回傳可用的原生 WebSocket 路由。
        # 訂閱商品清單透過連線建立後的 JSON 請求提交。
        return ['wss://api.upbit.com/websocket/v1']
    classify = staticmethod(classify)

    @staticmethod
    def replica_subscription(feeds):
        # ticket 是執行期識別，不改變 A/B 的採集設定。
        # 同組只送一個資料類型，以及該類型全部商品的 codes。
        return [{'ticket': str(uuid.uuid4())}, {'type': feeds[0]['channel'], 'codes': [f['symbol'] for f in feeds]},
                {'format': 'DEFAULT'}]

    @staticmethod
    def replica_symbol(obj, channel):
        # binary JSON 解碼後按原生 code 路由。
        # code 採交易所原生的報價幣在前格式，可直接對應訂閱清單。
        return obj.get('code') if isinstance(obj, dict) else None

    @staticmethod
    def replica_identity(channel, data, envelope):
        # sequential_id 是成交身分，不能當作必須連續的整數序號。
        # stream_type 可區別初始化與即時事件，保留來源提供的語義。
        kind = data.get('stream_type', 'REALTIME')
        if channel == 'trade': return (kind, data['sequential_id']), True, None, kind == 'SNAPSHOT'
        return (kind, data.get('timestamp')), False, None, kind == 'SNAPSHOT'
