"""採集共用設定、網路傳輸、限流與健康監控。"""
from email.utils import parsedate_to_datetime
from functools import lru_cache
from importlib import import_module
import hashlib
import json
import os
from pathlib import Path
import time
from urllib.parse import urlsplit


from common import STEP2_ROOT
from common.protocol import ADAPTERS

COLLECTOR_ROOT = STEP2_ROOT / '01_collector'
METADATA = STEP2_ROOT.parent.parent / 'share_code' / 'exchange_info'
if not METADATA.is_dir():
    METADATA = STEP2_ROOT.parent / 'exchange_info'  # Docker 映像內的來源副本。


def proxy_url(setting):
    # 統一解析 WS／REST 代理設定；只接受支援的 HTTP／HTTPS 代理。
    # 可從環境或設定取得代理 URL，再驗證協議是否受 HTTP 用戶端支援。
    if setting == 'environment':
        setting=next((os.environ[k] for k in ('https_proxy','HTTPS_PROXY','http_proxy','HTTP_PROXY','all_proxy','ALL_PROXY') if os.environ.get(k)),None)
    if setting and urlsplit(setting).scheme not in ('http','https'):
        raise ValueError('proxy must use http/https; SOCKS requires a separate connector')
    return setting


@lru_cache(maxsize=None)
def adapter(market):
    # 依市場 ID 載入專屬 Collector，避免將不相容協議混入共用傳輸層。
    # 多個同系列市場可指向同一個 adapter 類別，再由市場代碼選擇細節。
    return import_module(f'...collectors.{ADAPTERS[market]}', __package__).Collector


def decode_frame(raw, **json_options):
    # 行情走 JSON 解碼；舊紀錄也可能包含交易所定義的純文字控制訊息。
    # 回傳可供 adapter 分類的內容，讓控制回應與真正行情走不同分支。
    try:
        return json.loads(raw, **json_options)
    except json.JSONDecodeError:
        for market in ADAPTERS:
            if raw in adapter(market).text_heartbeat_replies:
                return raw.decode('ascii') if isinstance(raw, bytes) else raw
        raise


def key(feed):
    # 產生 market/symbol/channel 的穩定識別字，供狀態與日誌共同使用。
    # 同一市場與商品的不同來源會有不同鍵值，避免混用健康統計。
    return '/'.join(feed[k] for k in ('exchange', 'symbol', 'channel'))
def reason(exc):
    # 保留例外類型、訊息、errno 與原因鏈，方便區分網路與協議故障。
    # 將例外整理成可寫入 JSON 的物件，供重連日誌及 manifest 使用。
    return {'type': type(exc).__name__, 'message': str(exc), 'errno': getattr(exc, 'errno', None),
            'cause': repr(exc.__cause__) if exc.__cause__ else None}
def retry_after(value, default=30):
    # 解析 Retry-After 秒數或 HTTP 日期；無法解析時使用保守預設值。
    # 回傳距下次嘗試的非負秒數，供連線與 REST 的退避共用。
    try: return max(0, float(value))
    except (ValueError, TypeError):
        try: return max(0, parsedate_to_datetime(value).timestamp() - time.time())
        except (ValueError, TypeError, OverflowError): return default


class BaseCollector:
    """交易所公開行情協議、訂閱能力及來源 metadata。"""
    capability = 'sample_raw_only'
    requires_ack = True
    application_heartbeat = None
    text_heartbeat_replies = ()
    replica_group_limit = 100
    continuity_channels = {}
    replica_silence_seconds = {}
    isolated_assets = {}
    idle_seconds = 45
    fixed_ping = False
    connection_spacing = 0
    connection_limits = ((300, 150),)
    optional_channels = ()
    market_wide_channels = ()
    metadata_channels = {}
    probe_channels = ()
    publication_fields = frozenset()
    publication_object = None
    variant_fields = {}
    rest_policy = None
    time_unit = 'ms'
    batch_field = None
    unwrap_single = False

    @classmethod
    def feeds(cls, config, market):
        # 同一路由的商品和頻道共用展開方式，端點及事件時間單位由交易所提供。
        # 產生市場、商品、頻道的組合，讓後續傳輸邏輯只需處理一個 feed。
        return [dict(exchange=market, symbol=symbol, channel=channel, time_unit=cls.time_unit,
                     urls=cls.endpoints(market))
                for symbol in config['symbols'] for channel in cls.channels(market)]


    @staticmethod
    def control_fields(feed, obj):
        # 有應用層心跳的交易所可回傳要更新的觀察欄位。
        # 回傳空值表示此訊息沒有 adapter 專屬的健康欄位。
        return None

    @staticmethod
    def validate_event(data, channel, symbol):
        # 有欄位驗證規則的市場可在建立事件身分前檢查原文。
        # 共用基底接受已分類的事件，交易所可覆寫以拒絕必填欄位缺失的資料。
        pass

    @staticmethod
    def ws_asset(symbol):
        # 有分隔符的市場以第一段為基礎資產，例如 BTC-USDT-SWAP。
        if '-' in symbol:
            return symbol.partition('-')[0]
        # 連寫商品須完整匹配報價資產，避免將 ETHFIUSDT 或 BTCDOMUSDT 認成 ETH 或 BTC。
        quotes = ('USDT', 'USDC', 'FDUSD', 'USD', 'BUSD', 'TUSD', 'USDP', 'DAI',
                  'BTC', 'ETH', 'BNB', 'EUR', 'TRY', 'BRL', 'AUD', 'GBP', 'JPY', 'PLN', 'ZAR')
        # 連寫格式只在 BTC 或 ETH 後接完整已知報價幣時回傳基礎資產，其他組合回傳 None。
        if symbol[:3] in ('BTC', 'ETH') and symbol[3:] in quotes:
            return symbol[:3]
        return None

    @classmethod
    def replica_limit(cls, market):
        # 分組上限由各 adapter 宣告，跨市場差異可覆寫此方法。
        # 回傳值限制單一連線可承載的訂閱數，與設定的群組大小共同生效。
        return cls.replica_group_limit
    @classmethod
    def configure(cls, config, market):
        # 記錄本批次所選頻道及來源說明，Coinbase 的訂閱名稱對應到原生訊息類型。
        path = METADATA / (market + '.json')
        raw = path.read_bytes()
        details = {item['name']: item for item in json.loads(raw)['channelDetails']}
        channels = config.get('market_settings', {}).get(market, {}).get('channels', cls.channels(market))
        names = [name for channel in channels for name in cls.metadata_channels.get(channel, (channel,))]
        config['metadata'][market] = {'capability': cls.capability, 'channels': channels,
            'source_path': f'exchange_info/{path.name}', 'sha256': hashlib.sha256(raw).hexdigest(),
            'channel_details': [details[name] for name in names]}
    @staticmethod
    def query(feed):
        # 提供 WS URL 查詢參數擴充點；預設不加參數。
        # 交易所可在此指定原生時間精度等查詢選項。
        return {}
