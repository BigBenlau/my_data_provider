"""Coinbase Exchange 公開頻道協議；保留 matches／last_match 與 level2_batch 語義。"""
from common.coinbase import classify
from ..runtime.network.transport import BaseCollector

class Collector(BaseCollector):
    """交易所專屬的來源與協議實作；傳輸、落盤與日誌沿用 BaseCollector。"""
    publication_fields = set()
    time_unit = 'iso8601'
    metadata_channels = {'matches': ('match',), 'level2_batch': ('snapshot', 'l2update')}
    probe_channels = ('ticker',)
    variant_fields = {('coinbase', 'ticker'): ({'volume_24h', 'volume_30d'}, 'rolling_statistics_variant')}

    @staticmethod
    def control_fields(feed, obj):
        # 心跳內的交易序號作為觀察資訊，僅更新相符商品。
        # 回傳供健康監控使用的欄位，跨商品的心跳不更新本 feed。
        if obj.get('type') == 'heartbeat' and feed['symbol'] == obj.get('product_id'):
            return dict(heartbeat_trade_id=obj.get('last_trade_id'), heartbeat_sequence=obj.get('sequence'))

    # 僅列出具可靠原生事件身分的來源；身分不等於連續性保證。
    replica_strong_channels = ('matches', 'ticker')
    continuity_channels = {}
    replica_silence_seconds = {}
    handshake_limits = (300, 5)
    connection_limits = ((1, 8),)
    @staticmethod
    def default_symbols(market): 
        # 回傳該市場的原生商品代碼，避免把另一交易所的代碼直接套入。
        # 產生 BTC-USD、ETH-USD、SOL-USD，保留訂閱所需的連字號。
        return [s + '-USD' for s in ('BTC', 'ETH', 'SOL')]
    @staticmethod
    def channels(market): 
        # 列出該市場的原生來源；現貨與衍生品清單明確分開。
        # matches、level2_batch 與 ticker 各有獨立的原始來源。
        return ['matches', 'level2_batch', 'ticker']
    @staticmethod
    def endpoints(market):
        # 依市場回傳可用的原生 WebSocket 路由。
        # 回傳交易所公開行情入口，商品及頻道由訂閱訊息指定。
        return ['wss://ws-feed.exchange.coinbase.com']
    classify = staticmethod(classify)

    @staticmethod
    def replica_subscription(feeds):
        # heartbeat 只用於來源監控，正式輸出仍維持既有 channel。
        # 用 product_ids 選商品，並在同一連線觀察訂閱與心跳。
        return {'type': 'subscribe', 'product_ids': [f['symbol'] for f in feeds],
                'channels': ['matches', 'heartbeat'] if feeds[0]['channel']=='matches' else [feeds[0]['channel']]}

    @staticmethod
    def replica_symbol(obj, channel):
        # 同一商品可能有 heartbeat，實際訊息類別仍由 classify 檢查。
        # product_id 決定商品，再交由分類器判斷是否是這個 channel 的資料。
        return obj.get('product_id') if isinstance(obj, dict) else None

    @staticmethod
    def replica_identity(channel, data, envelope):
        # matches 與初始化 last_match 分開；level2_batch 無可靠連續序號。
        # 身分規則按訊息類型選擇，供主管保留無法可靠配對的事件。
        kind = data['type']
        if channel == 'matches': return (kind, data['trade_id']), True, None, False
        if channel == 'ticker' and 'sequence' in data:
            return (kind, data['sequence']), True, None, False
        return (kind, data.get('time')), False, None, kind == 'snapshot'
