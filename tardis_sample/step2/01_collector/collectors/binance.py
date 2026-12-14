"""Binance spot／USD-M 原始採集：來源、訂閱、REST 排程及序號觀察，不重建訂單簿。"""
import hashlib
import json
import math
from common import ProtocolError
from common.binance import classify, validate
from ..runtime.network.transport import BaseCollector, METADATA


# 預設連線參數與市場協議一起維護，採集範圍由 settings.json 統一指定。
CONNECTION_DEFAULTS = {
    "spot_ws": ["wss://stream.binance.com/stream", "wss://stream.binance.com:9443/stream"],
    "futures_ws": {
        "public": ["wss://fstream.binance.com/public/stream", "wss://fstream.binance.com/stream"],
        "market": ["wss://fstream.binance.com/market/stream"],
        "trade": ["wss://fstream.binance.com/stream", "wss://fstream.binance.com/public/stream", "wss://fstream.binance.com/market/stream"]
    },
    "rest": {
        "binance": "https://api.binance.com/api/v3",
        "binance-futures": "https://fapi.binance.com/fapi/v1"
    },
    "oi_interval": 6,
    "snapshot_interval": None,
    "rest_weight_per_minute": {"binance": 1200, "binance-futures": 1200},
    "stale_seconds": {"trade": 120, "bookTicker": 60, "depth": 60, "ticker": 15, "markPrice@1s": 10, "openInterest": 30}
}


class RestPolicy:
    """Binance REST 的路由、回應欄位、權重及配額分配。"""
    channels = ('depthSnapshot', 'openInterest')
    snapshot = 'depthSnapshot'
    metadata_channel = 'exchangeInfo'
    metadata_interval = 3600
    regular_percent = 70
    snapshot_percent = 20
    usable_percent = regular_percent + snapshot_percent
    used_weight_header = 'x-mbx-used-weight-1m'
    weight_kind = 'REQUEST_WEIGHT'
    throttle_statuses = (418, 429)
    time_unit = 'ms'

    @staticmethod
    def cost(market, channel):
        # 一千檔深度在現貨與期貨使用不同權重。
        # 排程器用回傳值扣減權重配額，每次 HTTP 呼叫的成本依端點計算。
        if channel == 'recentTrades':
            return 25 if market=='binance' else 5
        if channel == 'depthSnapshot':
            return 50 if market == 'binance' else 20
        if market == 'binance' and channel == 'ticker/bookTicker':
            return 2
        return 20 if market == 'binance' and channel == 'exchangeInfo' else 1

    @staticmethod
    def request(config, market, symbol, channel):
        # 固定席位使用相同的原生端點與深度限制。
        # 回傳請求所需的路徑與參數；快照請求帶入商品和深度限制。
        params = {'symbol': symbol} if symbol else {}
        if channel == 'depthSnapshot':
            params['limit'] = 1000
        path = 'depth' if channel == 'depthSnapshot' else channel
        return config['rest'][market] + '/' + path, params

    @staticmethod
    def dependency(market, channel):
        # 快照須等相應的增量來源訂閱並收訊。
        # 回傳要先就緒的 WS channel，供 worker 決定何時可領取快照任務。
        if channel == 'depthSnapshot':
            return 'depth@100ms' if market == 'binance' else 'depth@0ms'
        return None

    @staticmethod
    def check_snapshot(snapshot, last_depth_u):
        # REST 快照若落後於請求前已收到的深度，保存原文並重試，避免離線重播一直等不到接合點。
        update_id = int(snapshot['lastUpdateId'])
        if last_depth_u is not None and update_id < last_depth_u:
            raise ProtocolError(f'stale depth snapshot: lastUpdateId={update_id}, depth_u={last_depth_u}')
        if not snapshot['bids'] or not snapshot['asks']:
            raise ProtocolError('empty depth snapshot')

    @staticmethod
    def requested_interval(config, channel):
        # 採集設定分別指定未平倉量及快照的期望週期。
        # 這個值保留使用者期望，用來和配額推算出的實際間隔對照。
        return config['oi_interval'] if channel == 'openInterest' else config['snapshot_interval']

    @classmethod
    def interval(cls, config, market, channel, capacity):
        # 兩種來源同時啟用時，在例行預算內按六比四分配權重。
        settings = config['market_settings'][market]
        requested = cls.requested_interval(config, channel)
        if requested is None:
            return None
        both = config['snapshot_interval'] is not None and set(cls.channels).issubset(settings['channels'])
        share = (.6 if channel == 'openInterest' else .4) if both else 1
        unit = 5 if channel == 'openInterest' else 60
        # 商品越多，完成一次輪詢所耗的總權重越高，排程週期會相應拉長。
        per_minute = len(settings['symbols']) * cls.cost(market, channel)
        seconds = per_minute * 60 / (capacity * (cls.regular_percent / 100) * share)
        return max(requested, math.ceil(seconds / unit) * unit)

    @staticmethod
    def rate_limits(data, symbols, configured_cap):
        # 先核對市場商品，再解析交易所聲明的權重與請求數視窗。
        # 從 exchangeInfo 解析可用限額；缺少已設定商品時立即揭露設定問題。
        missing = set(symbols) - {x['symbol'] for x in data['symbols']}
        if missing:
            raise ValueError(f'unknown symbols: {sorted(missing)}')
        limits = [int(r['limit']) / int(r['intervalNum']) for r in data['rateLimits']
                  if r['rateLimitType'] == 'REQUEST_WEIGHT' and r['interval'] == 'MINUTE']
        if not limits:
            raise ValueError('exchangeInfo missing minute weight limit')
        units = {'SECOND': 1, 'MINUTE': 60, 'HOUR': 3600, 'DAY': 86400}
        windows = [(r['rateLimitType'], units[r['interval']] * int(r['intervalNum']), int(r['limit']))
                   for r in data['rateLimits'] if r['rateLimitType'] in ('REQUEST_WEIGHT', 'RAW_REQUESTS')
                   and r['interval'] in units]
        return min(int(min(limits)), configured_cap), windows


class Collector(BaseCollector):
    """交易所專屬的來源與協議實作；傳輸、落盤與日誌沿用 BaseCollector。"""
    publication_fields = {'E'}
    publication_object = 'data'
    rest_policy = RestPolicy
    optional_channels = ('forceOrder',)
    probe_channels = ('trade', 'bookTicker', 'depth@0ms', 'depth@100ms', 'ticker', 'markPrice@1s')
    variant_fields = {('binance', 'depth@100ms'): ({'E'}, 'publication_timestamp_variant')}
    validate_event = staticmethod(validate)
    capability = 'binance_full_sources'
    connection_spacing = .04
    # 僅列出具可靠原生事件身分的來源；身分不等於連續性保證。
    replica_strong_channels = ('trade', 'bookTicker', 'depth@100ms', 'depth@0ms')
    continuity_channels = {'depth@100ms': 'U/u range', 'depth@0ms': 'pu/u predecessor'}
    replica_silence_seconds = {'ticker': 15, 'markPrice@1s': 10}
    isolated_assets = {('binance-futures','bookTicker'): ('BTC',),
                       ('binance-futures','depth@0ms'): ('BTC','ETH')}
    handshake_limits = (240, 4)
    connection_limits = ((300, 300), (1, 5))
    @staticmethod
    def configure(config, market):
        # 用本地來源 JSON 驗證 Binance 必要 channel 與頻率，保存來源雜湊供追溯。
        # 將資料來源與配置版本寫入 metadata，供 manifest 記錄當時的來源依據。
        for name in ('snapshot_interval', 'oi_interval', 'rest_timeout'):
            if name == 'snapshot_interval' and config[name] is None:
                continue
            if config[name] <= 0:
                raise ValueError(f'{name} must be positive')
        path = METADATA / (market + '.json'); data = json.loads(path.read_text())
        details = {c['name']: c for c in data['channelDetails']}
        names = ['trade', 'bookTicker', 'depth', 'depthSnapshot']
        if market == 'binance-futures': names += ['ticker', 'markPrice', 'forceOrder', 'openInterest']
        for name in names:
            if not details[name].get('sourceFor'): raise ValueError(f'missing sourceFor: {market}/{name}')
        if market == 'binance' and details['depth']['frequency'] != '100ms': raise ValueError('spot depth metadata changed')
        if market == 'binance-futures' and 'depth@0ms' not in details['depth']['additionalInfo']: raise ValueError('futures depth metadata changed')
        config['metadata'][market] = {'sha256': hashlib.sha256(path.read_bytes()).hexdigest(),
            'source_path': f'exchange_info/{path.name}', 'channels': [details[n] for n in names]}
    @staticmethod
    def channels(market):
        # 列出該市場的原生來源；現貨與衍生品清單明確分開。
        # 兩個市場均收成交、最佳報價、深度及快照；期貨另外有衍生品來源。
        names = ['trade', 'bookTicker', 'depth@100ms' if market == 'binance' else 'depth@0ms', 'depthSnapshot']
        return names + (['ticker', 'markPrice@1s', 'openInterest', 'forceOrder'] if market == 'binance-futures' else [])
    @classmethod
    def feeds(cls, config, market):
        # 展開每個商品／channel 的端點與時間單位，由共用分組器依頻率及負載安排連線。
        # 每個 feed 帶有市場、原生商品代碼、channel、可用路由及時間單位。
        result = []
        for symbol in config['symbols']:
            for channel in cls.channels(market):
                if channel in ('depthSnapshot', 'openInterest'): continue
                route = 'trade' if channel == 'trade' else ('public' if channel.startswith('depth') or channel == 'bookTicker' else 'market')
                result.append(dict(exchange=market, symbol=symbol, channel=channel,
                    urls=config['spot_ws'] if market == 'binance' else config['futures_ws'][route],
                    time_unit='us' if market == 'binance' else 'ms'))
        return result
    classify = staticmethod(classify)
    @staticmethod
    def query(feed):
        # Binance spot 要求微秒事件時間；futures 保留原生毫秒。
        # 回傳的查詢參數只控制來源時間精度，事件欄位仍以原文保存。
        return {'timeUnit': 'microsecond'} if feed['time_unit'] == 'us' else {}

    @staticmethod
    def replica_subscription(feeds):
        # 合併同一路由／channel 的商品訂閱，不更換原生 channel。
        # 訂閱字串使用小寫商品，紀錄本身仍按設定中的商品代碼歸類。
        return {'method': 'SUBSCRIBE', 'params': [f'{f["symbol"].lower()}@{f["channel"]}' for f in feeds], 'id': 1}

    @staticmethod
    def replica_symbol(obj, channel):
        # combined stream 的商品位於 data；清算另包在 o。
        # 取出原生商品後，群組連線才能把事件派給對應的 feed。
        if not isinstance(obj, dict): return None
        data = obj.get('data', {})
        if channel == 'forceOrder': data = data.get('o', {})
        return data.get('s')

    @staticmethod
    def replica_identity(channel, data, envelope):
        # 成交與深度採原生 ID；時間事件使用跨副本配對，避免誤刪合法重複。
        from ..runtime.replicas.replica_protocol import stream_marker
        # 辨識結果供兩路副本比對與觀察缺口，實際寫入由合併器決定。
        if channel == 'trade': return ('trade', data['t']), True, None, False
        if channel == 'bookTicker': return ('book', data['u']), True, None, False
        if channel.startswith('depth@'):
            mark = stream_marker(channel, data['u'], data.get('pu'), data['U'])
            return ('depth', data['U'], data['u'], data.get('pu')), True, mark, False
        if channel == 'forceOrder':
            return ('liquidation', data.get('E'), data['o']['T']), False, None, False
        return (channel, data['E']), False, None, False
