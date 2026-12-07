"""雙副本共用設定、版本識別與分組；所有角色使用同一程式及映像。"""
import hashlib
import json
from copy import deepcopy
from threading import TIMEOUT_MAX
from pathlib import Path
from collections import defaultdict
from common import STEP2_ROOT
from common.protocol import ADAPTERS, FAMILIES
from .network.transport import COLLECTOR_ROOT, METADATA, adapter
from ..collectors.binance import CONNECTION_DEFAULTS

DEFAULTS = {
    'verify_seconds': 10, 'match_events': 3,
    'match_wait_seconds': 5, 'candidate_timeout': 120, 'heartbeat_seconds': 5,
    'worker_timeout': 20,
    'segment_seconds': 60, 'spool_max_bytes': 2 * 1024**3, 'min_free_gib': 2,
    'batch_size': 2048, 'flush_seconds': .25, 'group_size': 100,
    'rest_concurrency': 6,
    'repair_grace_seconds': 15, 'repair_cooldown_seconds': 60,
    'index_hot_seconds': 86400, 'archive_batch_size': 4096, 'index_maintenance_seconds': 5,
    'batch_max_bytes': 16 * 1024**2,
}


def stable_json(value):
    # 只正規化封裝與索引；原生 raw 字串不重新排版。
    # 以排序過的鍵及固定分隔符產生字串，讓同內容重算可得相同輸入。
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), default=str)


def fingerprint(value):
    # 用固定序列化建立設定或事件指紋，不使用不穩定的 Python hash。
    # 回傳 SHA-256 十六進位字串，可跨程序比對同一份序列化內容。
    return hashlib.sha256(stable_json(value).encode()).hexdigest()


def code_version():
    # 啟動器與固定席位以採集程式指紋確認版本。
    # 先逐檔雜湊再合成總指紋，讓程序檢查載入的採集版本。
    return fingerprint(code_hashes())


def code_hashes():
    # 只納入第 01 階段及共用程式，並以相對路徑在主機與映像內重現。
    # 回傳相對路徑對應檔案 SHA-256，供 manifest 與交接契約引用。
    paths = [*COLLECTOR_ROOT.glob('*.py'), *(STEP2_ROOT / 'common').glob('*.py')]
    for directory in ('collectors', 'runtime', 'storage', 'deploy'):
        paths.extend((COLLECTOR_ROOT / directory).rglob('*.py'))
    # 容器內執行的探針屬於採集版本；僅在主機讀 Docker 日誌的工具可獨立更新。
    paths.extend(COLLECTOR_ROOT/'ops'/name for name in ('capture_health.py','ws_health.py','status.py','batch_docker.py'))
    paths.extend(COLLECTOR_ROOT/'deploy'/name for name in ('compose.yaml','Dockerfile'))
    hashes = {str(path.relative_to(STEP2_ROOT)): hashlib.sha256(path.read_bytes()).hexdigest() for path in paths}
    for market in ADAPTERS:
        path = METADATA / (market + '.json')
        hashes['exchange_info/' + path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
    return hashes


SYMBOL_FORMAT = {
    'binance': '{}USDT', 'binance-futures': '{}USDT', 'bybit': '{}USDT', 'bybit-spot': '{}USDT',
    'okex': '{}-USDT', 'okex-swap': '{}-USDT-SWAP', 'coinbase': '{}-USD', 'upbit': 'KRW-{}',
}


def load_settings(path=None, markets=None, symbols=None):
    # 預設採集設定列出的全部市場與基礎幣；命令列僅能縮小這份清單。
    source = json.loads((Path(path) if path else COLLECTOR_ROOT / 'settings.json').read_text())
    channels = source['markets']
    tokens = source['tokens']
    if not isinstance(channels, dict) or not channels or set(channels) - ADAPTERS.keys():
        raise ValueError('markets must map known markets to native channel lists')
    if (not isinstance(tokens, list) or not tokens or
            any(not isinstance(t,str) or not t.isascii() or not t.isalnum() or t != t.upper() for t in tokens)
            or len(tokens) != len(set(tokens))):
        raise ValueError('tokens must be unique uppercase base assets')
    for name, requested, available in [('markets',markets,channels), ('symbols',symbols,tokens)]:
        if requested is not None and (not requested or len(requested)!=len(set(requested)) or set(requested)-set(available)):
            raise ValueError(f'unknown, empty or duplicate --{name}: {requested}')
    return dict(source, tokens=[t for t in tokens if symbols is None or t in symbols],
                markets={m:c for m,c in channels.items() if markets is None or m in markets})


def group_config(family, path=None, *, settings=None):
    # 每席只展開所屬交易所，所有席位使用同一份批次設定快照。
    source = settings if settings is not None else load_settings(path)
    markets = {m:dict(symbols=[SYMBOL_FORMAT[m].format(t) for t in source['tokens']], channels=channels)
               for m,channels in source['markets'].items() if ADAPTERS[m] == family}
    if not markets:
        raise ValueError(f'no configured markets for {family}')
    result = {**deepcopy(CONNECTION_DEFAULTS), **source.get('binance', {})} if family == 'binance' else {}
    result.update(family=family, markets=list(markets), market_settings=markets, metadata={},
                  proxy=source.get('proxy','environment'), rest_timeout=source.get('rest_timeout',12),
                  redundancy={**DEFAULTS, **source.get('redundancy', {})})
    for market, settings in markets.items():
        validate_market(result, market, settings)
    for name in DEFAULTS:
        if type(DEFAULTS[name]) in (int, float) and result['redundancy'][name] <= 0:
            raise ValueError(f'redundancy.{name} must be positive')
    if type(result['redundancy']['group_size']) is not int: raise ValueError('group_size must be a positive integer')
    wait = result['redundancy'].get('spool_capacity_wait_seconds', 10)
    if type(wait) not in (int, float) or not 0 <= wait <= TIMEOUT_MAX:
        raise ValueError('spool_capacity_wait_seconds must be a nonnegative supported timeout')
    if result['redundancy']['verify_seconds'] < 10 or result['redundancy']['match_events'] < 3:
        raise ValueError('handover requires at least 10 seconds and three common events')
    result['symbols'] = sorted({s for m in markets.values() for s in m['symbols']})
    result['config_hash'] = fingerprint(result)
    return result


def validate_market(config, market, settings):
    # 商品代碼與 channel 按市場檢查；不把其他市場代碼默默轉換。
    # 整理商品與頻道後呼叫對應 adapter，將來源及連續性規則寫回設定。
    symbols = settings['symbols']
    channels = settings['channels']
    if not symbols or len(set(symbols)) != len(symbols):
        raise ValueError('empty or duplicate symbols')
    if any(not s.isascii() or not s.replace('-', '').isalnum() for s in symbols):
        raise ValueError('invalid symbol')
    if (not isinstance(channels, list) or not channels or any(not isinstance(c,str) for c in channels)
            or len(set(channels)) != len(channels) or not set(channels) <= set(adapter(market).channels(market))):
        raise ValueError(f'{market}: unknown or duplicate channel')
    # 新報價幣的連寫商品可明確登記基礎資產，分組時無須額外連線查詢。
    overrides = settings.get('base_assets', {})
    if not isinstance(overrides, dict) or not set(overrides) <= set(symbols):
        raise ValueError(f'{market}: base_assets must map configured symbols to assets')
    if any(not isinstance(asset, str) or not asset.strip() for asset in overrides.values()):
        raise ValueError(f'{market}: invalid base asset')
    settings.update(symbols=symbols, channels=channels)
    local = dict(config, symbols=symbols, managed=True)
    adapter(market).configure(local, market)
    config['metadata'][market]['continuity_verification'] = adapter(market).continuity_channels
    config['metadata'][market]['silence_seconds'] = adapter(market).replica_silence_seconds


def configured_feeds(config):
    # 展開所有選取的 WS 來源；REST 來源由共用排程建立。
    # 保留設定清單選中的頻道，每個 feed 包含後續分組連線所需的參數。
    result = []
    for market, settings in config['market_settings'].items():
        local = dict(config, symbols=settings['symbols'])
        for feed in adapter(market).feeds(local, market):
            if feed['channel'] in settings['channels']:
                result.append(feed)
    return result


def feed_groups(config):
    # 只合併同市場、同路由、同協議選項的商品，頻道與高流量隔離策略由交易所決定。
    buckets = defaultdict(list)
    for feed in configured_feeds(config):
        market, symbol = feed['exchange'], feed['symbol']
        overrides = config['market_settings'][market].get('base_assets', {})
        asset = overrides.get(symbol) or adapter(market).ws_asset(symbol.upper())
        isolated = adapter(market).isolated_assets.get((market,feed['channel']), ())
        bucket = asset.upper() if asset and asset.upper() in isolated else ('others' if isolated else 'all')
        if feed['channel'] in adapter(market).market_wide_channels:
            bucket = 'market'
        buckets[(market, feed['channel'], tuple(feed['urls']), bucket, stable_json(adapter(market).query(feed)))].append(feed)
    groups = []
    offsets = defaultdict(int)
    # 把同類來源按訂閱上限切成多組，每組維護自己的商品對照表。
    for (market, channel, urls, bucket, query), items in sorted(buckets.items()):
        # 每組獨立套用訂閱上限；固定排序讓所有副本產生相同的訂閱與修復目標。
        size = min(config['redundancy']['group_size'], adapter(market).replica_limit(market))
        if bucket == 'market':
            size = len(items)
        items.sort(key=lambda f: f['symbol'])
        for start in range(0, len(items), size):
            members = items[start:start + size]
            prefix = f'{market}/{channel}/{bucket}'
            index = offsets[prefix]
            offsets[prefix] += 1
            groups.append({'id': f'{prefix}/{index}', 'feeds': members,
                           'urls': list(urls), 'lookup': {f['symbol']: f for f in members}})
    return groups


def source_inventory(config):
    # 預建來源清單，讓安靜的清算與沒有收到資料的來源仍出現在狀態中。
    # 鍵採用市場／商品／channel，便於將設定清單和實際收到的來源比較。
    return {f'{market}/{symbol}/{channel}': dict(exchange=market, symbol=symbol, channel=channel)
            for market, settings in config['market_settings'].items()
            for symbol in settings['symbols'] for channel in settings['channels']}


def identity(config):
    # 不包含 worker 名稱與暫存路徑，使 A/B 的驗證身分完全相同。
    # 回傳設定與程式的內容指紋，供固定席位開啟批次時核對。
    contents = {k:v for k,v in config.items() if k != 'config_hash'}
    return {'config_hash': fingerprint(contents), 'code_hash': code_version()}
