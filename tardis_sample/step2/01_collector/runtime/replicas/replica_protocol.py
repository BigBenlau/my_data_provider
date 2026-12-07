"""副本協議工具：批次拆分與原生事件識別；不建立價位狀態。"""
import hashlib
import json
from datetime import datetime
from decimal import Decimal
from common.protocol import decode
from ..network.transport import adapter
from ...storage.raw import json_text


RULE_VERSION = 3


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


def atoms(record):
    # 只讓真實行情進入正式輸出；控制訊息由 worker 日誌處理。
    # 將一份接收封裝拆為可比較的原生事件，附上來源身分、摘要及可用的序號資訊。
    obj = decode(record)
    market, channel = record['exchange'], record['channel']
    cls = adapter(market)
    if record['kind'] == 'rest':
        cls.validate_event(obj, channel, record['symbol'])
        ident = record['request_id']
        return [dict(record=record, ident=ident, digest=native_hash(obj), strong=True,
                     marker=None, snapshot=cls.rest_policy is not None and channel == cls.rest_policy.snapshot)]
    kind, data = cls.classify(record, obj)
    if kind != 'data':
        raise ValueError('not a matching data message')
    cls.validate_event(data, channel, record['symbol'])
    values = data.get(cls.batch_field) if cls.batch_field else None
    split = isinstance(values, list)
    result = []
    single = values if cls.unwrap_single and isinstance(values, dict) else data
    for index, value in enumerate(values if split else [single]):
        if not isinstance(value, dict):
            raise ValueError('native event must be object')
        ident, strong, marker, snapshot = cls.replica_identity(channel, value, obj)
        item = dict(record)
        native = {**obj, cls.batch_field: [value]} if split else obj
        if split:
            item.update(raw=json_text(native), encoding='utf8',
                        batch_split_version=1, batch_index=index, batch_size=len(values))
        variant = variant_signature(record, native)
        trade = market in ('binance', 'binance-futures') and channel == 'trade'
        digest = variant['digest'] if trade else native_hash(native)
        result.append(dict(record=item, ident=native_hash(ident), digest=digest, strong=strong,
                           marker=marker, snapshot=snapshot, variant=None if trade else variant,
                           trade_clock=trade_clock(record,value) if not snapshot else None))
    return result


def variant_signature(record, native):
    # 僅 Binance trade 使用去除 E 的摘要去重；其他頻道仍只用來分類差異。
    # 依市場與頻道挑出變體的比較欄位，以辨識內容相同但發布時間有異的訊息。
    market, channel = record['exchange'], record['channel']
    rule = adapter(market).variant_fields.get((market, channel))
    cls = adapter(market)
    fields, category = rule or (cls.publication_fields, 'publication_timestamp_variant')
    if not fields:
        return None
    name = cls.publication_object
    base = native.get(name) if name else native
    if not isinstance(base, dict):
        return None
    cleaned = {k: v for k, v in base.items() if k not in fields}
    return dict(category=category, digest=native_hash({**native, name: cleaned} if name else cleaned))


def subscription(group):
    # 每組只送一份相同訂閱；各交易所決定自己的封裝與限制。
    # 把同組 feed 完整交給交易所 adapter，由 adapter 產生線上訂閱請求。
    return adapter(group['feeds'][0]['exchange']).replica_subscription(group['feeds'])


def classify_group(group, obj):
    # 從原生路由直接定位商品，避免每筆資料掃描所有訂閱。
    # 先由 adapter 擷取商品並查群組的 lookup，再判斷該訊息是行情還是控制回應。
    sample = group['feeds'][0]
    cls = adapter(sample['exchange'])
    symbol = cls.replica_symbol(obj, sample['channel'])
    if symbol in group['lookup']:
        feed = group['lookup'][symbol]
        kind, _ = cls.classify(feed, obj)
        return kind, [feed]
    acknowledged = []
    for feed in group['feeds']:
        kind, _ = cls.classify(feed, obj)
        if kind == 'error':
            return 'error', []
        if kind == 'ack':
            acknowledged.append(feed)
    return ('ack', acknowledged) if acknowledged else ('control', [])


def stream_marker(channel, last, previous=None, first=None, reset=False):
    # 僅封裝序號觀察值；沒有明確前序語義時不推論整數連續。
    # 回傳尾序號、前序及範圍起點，供缺口檢查套用對應市場的規則。
    return {'u': int(last), 'previous': int(previous) if previous is not None else None,
            'first': int(first) if first is not None else None, 'reset': reset}


class Decoder:
    def __init__(self):
        # 耐久去重仍查完整索引；小型快取只重用逐位元相同封包的解析結果。
        # 有界快取只儲存解碼成果，程序重啟後的副本辨識仍由持久索引負責。
        from collections import OrderedDict
        self.recent = OrderedDict()

    def events(self, record):
        # 只快取短小的單筆 WS。接收時間、session 與本次交付序號每次重新附上。
        # 相同原文可以重用解析結果，但每筆事件仍引用這次收到的封裝。
        raw = record['raw']
        if record['kind'] != 'ws' or len(raw) > 1024:
            return atoms(record)
        key = (record['exchange'],record['symbol'],record['channel'],record.get('encoding'),raw)
        cached = self.recent.get(key)
        if cached is not None:
            self.recent.move_to_end(key)
            return [dict(cached,record=record)]
        events = atoms(record)
        if len(events)==1 and 'batch_split_version' not in events[0]['record']:
            self.recent[key] = {k:v for k,v in events[0].items() if k!='record'}
            if len(self.recent)>2048:
                self.recent.popitem(last=False)
        return events
