"""純資料身分、來源清單、原生時鐘與穩定雜湊。"""
import hashlib
import json
from datetime import datetime
from decimal import Decimal

WINDOW_US = 600_000_000


def key(feed):
    # 產生 market/symbol/channel 的穩定識別字，供狀態與日誌共同使用。
    # 同一市場與商品的不同來源會有不同鍵值，避免混用健康統計。
    return '/'.join(feed[k] for k in ('exchange', 'symbol', 'channel'))


def source_inventory(config):
    # 預建來源清單，讓安靜的清算與沒有收到資料的來源仍出現在狀態中。
    # 鍵採用市場／商品／channel，便於將設定清單和實際收到的來源比較。
    return {f'{market}/{symbol}/{channel}': dict(exchange=market, symbol=symbol, channel=channel)
            for market, settings in config['market_settings'].items()
            for symbol in settings['symbols'] for channel in settings['channels']}


def stable_json(value):
    # 只正規化封裝與索引；原生 raw 字串不重新排版。
    # 以排序過的鍵及固定分隔符產生字串，讓同內容重算可得相同輸入。
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), default=str)


def fingerprint(value):
    # 用固定序列化建立設定或事件指紋，不使用不穩定的 Python hash。
    # 回傳 SHA-256 十六進位字串，可跨程序比對同一份序列化內容。
    return hashlib.sha256(stable_json(value).encode()).hexdigest()


def native_text(value):
    # 排序物件鍵；數字保持 JSON 數值型別及完整精度，陣列維持原順序。
    # 以可重現的文字表示原生內容，供不同副本比較同一事件的摘要。
    if isinstance(value, dict):
        return '{' + ','.join(json.dumps(k) + ':' + native_text(value[k]) for k in sorted(value)) + '}'
    if isinstance(value, (list, tuple)):
        return '[' + ','.join(native_text(v) for v in value) + ']'
    if isinstance(value, Decimal):
        sign, digits, exponent = value.as_tuple()
        if not any(digits):
            return '0'
        digits = ''.join(map(str, digits))
        trimmed = digits.rstrip('0')
        exponent += len(digits) - len(trimmed)
        if exponent >= 0 and len(trimmed) + exponent < 5000:
            return ('-' if sign else '') + trimmed + '0' * exponent
        return ('-' if sign else '') + trimmed + 'e' + str(exponent)
    return json.dumps(value, allow_nan=False)


def native_hash(value):
    # 大多數交易所以字串報價，標準編碼器可快速完成相同的排序。
    # 標準 JSON 無法直接處理的精確數字改走精確序列化，再計算內容摘要。
    try:
        encoded = json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)
    except TypeError:
        encoded = native_text(value)
    return hashlib.sha256(encoded.encode()).hexdigest()


def trade_clock(record, value):
    # 缺乏可信成交時鐘時仍按原生 ID 正常歸檔，不因診斷欄位拒絕整批。
    try:
        return native_clock(record,value)
    except (KeyError,ValueError,TypeError,OverflowError,AttributeError):
        return None


def native_clock(record, value):
    # 遲到告警只採用真正的成交時鐘，排除重連快照及 Coinbase 的歷史 last_match。
    channel = record['channel']
    if record['exchange'] in ('binance','binance-futures') and channel=='trade':
        return value['t'],int(value['T'])*(1 if record.get('time_unit')=='us' else 1000)
    if channel=='publicTrade':
        return value['i'],int(value['T'])*1000
    if channel in ('trades','trades-all') and 'tradeId' in value:
        return value['tradeId'],int(value['ts'])*1000
    if channel=='matches' and value.get('type')=='match':
        return value['trade_id'],int(datetime.fromisoformat(value['time'].replace('Z','+00:00')).timestamp()*1e6)
    if record['exchange']=='upbit' and channel=='trade' and value.get('stream_type')!='SNAPSHOT' and value.get('trade_timestamp'):
        return value['sequential_id'],int(value['trade_timestamp'])*1000
