"""按輸入序號交錯讀取，全重疊區使用正式 adapter 的事件身分和十分鐘窗口。"""
from importlib import import_module
from contextlib import closing, ExitStack
import heapq
import sqlite3

from common import LOG
from common.protocol import classify, decode
from .sources import records

key = import_module("01_collector.runtime.network.transport").key
Decoder = import_module("01_collector.runtime.replicas.replica_protocol").Decoder
WINDOW_US = import_module("01_collector.storage.window").WINDOW_US


def events(decoder, row, counts):
    # 舊版 message/data 沿用 02 的種類判定。已拆過的成員沿用原始位置及文字。
    if row['kind']=='event':
        return [dict(record=row,strong=False)]
    if row['kind'] in ('message', 'data'):
        rest = row['channel'] in ('depthSnapshot', 'openInterest')
        row = dict(row, kind='rest' if rest else 'ws', generation=row.get('generation',-1),legacy_schema=True)
    try:
        if row['kind'] == 'rest' and not row.get('request_id'):
            return [dict(record=row, strong=False)]
        parts = decoder.events(row)
        if not parts:
            raise ValueError('empty native batch')
        if row.get('batch_split_version') and len(parts) == 1:
            parts[0]['record'] = row
        return parts
    except (ValueError, KeyError, TypeError, AttributeError, IndexError, OverflowError) as exc:
        # 新 adapter 不認識的舊行情保留原文和原因，不能只靠時間或價量刪除。
        if row['raw']=='pong' or str(exc)=='not a matching data message' and known_control(row):
            return []
        counts['validation_errors'] += 1
        if counts['validation_errors'] <= 5:
            LOG.warning('event=history_unclassified feed=%s seq=%s error=%s', key(row), row['seq'], exc)
        return [dict(record=dict(row, validation_error=str(exc)), strong=False)]


def known_control(row):
    # 部分舊 run 將 ACK 和心跳包成 ws。只忽略可辨別的控制原文，錯路由行情仍留待覆核。
    obj = decode(row)
    kind, _ = classify(row,obj)
    return kind=='ack' or (kind=='control' and isinstance(obj,dict) and
            (obj.get('type') in ('subscriptions','heartbeat') or obj.get('op') in ('pong','ping','subscribe')
             or obj.get('event')=='subscribe' or 'result' in obj and 'id' in obj))


class Copies:
    def __init__(self, db):
        # 暫存庫不交付，僅存仍在比較窗口內的摘要，限制 SQLite 頁快取。
        self.db, self.feeds = db, {}
        db.executescript("""
            PRAGMA journal_mode=OFF;
            PRAGMA synchronous=OFF;
            PRAGMA cache_size=-32768;
            CREATE TABLE seen(seq INTEGER PRIMARY KEY,feed,ident,digest,variant,stamp,origin);
            CREATE INDEX match_event ON seen(feed,ident);
            CREATE INDEX expire ON seen(stamp);
        """)

    def compare(self, event, origin, seq, counts):
        # 與正式合併器一樣先比較所有已知版本，只有可靠身分且內容相同才省略。
        row = event['record']
        if not event['strong']:
            row['identity_unverified'] = True
            counts['identity_unverified'] += 1
            return row
        name = key(row)
        feed = self.feeds.setdefault(name, len(self.feeds))
        stamp, ident = row['local_timestamp'], event['ident']
        digest = bytes.fromhex(event['digest'])
        variant = event.get('variant')
        signature = bytes.fromhex(variant['digest']) if variant else None
        previous, category = None, 'native_content_conflict'
        sql = 'SELECT seq,digest,variant,origin FROM seen WHERE feed=? AND ident=? AND stamp BETWEEN ? AND ?'
        for prior, known, base, source in self.db.execute(sql, (feed, ident, stamp-WINDOW_US, stamp+WINDOW_US)):
            if known == digest:
                counts['duplicates'] += 1
                if source != origin:
                    counts['cross_input_duplicates'] += 1
                return None
            previous = prior
            if signature and signature == base:
                category = variant['category']
        self.db.execute('INSERT INTO seen VALUES(?,?,?,?,?,?,?)', (seq, feed, ident, digest, signature, stamp, origin))
        if previous is not None:
            row.update(content_conflict=True, conflict_category=category, history_previous_seq=previous)
            counts[category] += 1
            if category == 'native_content_conflict' and counts[category] <= 5:
                LOG.warning('event=history_conflict feed=%s previous_seq=%s seq=%s', name, previous, seq)
        return row


def stream(sources):
    # 每條輸入只預讀一列。同一接收時間按參數次序決定先後，單一路徑永遠遵守原 seq。
    with ExitStack() as stack:
        inputs = [stack.enter_context(closing(src.records() if hasattr(src, 'records') else records(src))) for src in sources]
        heap = []
        for i, rows in enumerate(inputs):
            item = next(rows, None)
            if item is not None:
                heapq.heappush(heap, (item[0], i, item[1]))
        while heap:
            order, i, row = heapq.heappop(heap)
            yield order, i, row
            item = next(inputs[i], None)
            if item is not None:
                heapq.heappush(heap, (item[0], i, item[1]))


def observe(src, row):
    # 逐來源保留實際首末接收時間及筆數，辨識整組有重疊但個別商品靜默的情況。
    stamp = row['local_timestamp']
    feed = src.info.setdefault('feeds', {}).setdefault(key(row), [stamp, stamp, 0])
    feed[0] = min(feed[0], stamp)
    feed[1] = max(feed[1], stamp)
    feed[2] += 1


def envelope(row, src, index, seq):
    # 同時保留原始接收身分及轉檔前的正式位置，已是 A/B 成品的來源 session 不可被覆蓋。
    row.setdefault('source_run_id', src.manifest.get('run_id'))
    row.setdefault('source_session', row.get('session'))
    if row.get('worker_id') in ('A', 'B'):
        row.setdefault('source_slot', row['worker_id'])
    row.update(history_input=index,history_seq=row['seq'],seq=seq,merge_schema_version=3)
    if row.get('exchange') in ('binance','binance-futures') and row['channel'].startswith('depth') and not (
            row.get('merged') or row.get('request_started_us') is not None or getattr(src,'slot',None)):
        # 控制事件配對依原始 session 與 generation，不能以接收時間虛構請求時間。
        row.update(snapshot_protocol='control',merged=False,session=f"history:{index}:{row.get('session')}")
    else:
        row.update(merged=True,session=f'merged:{row["exchange"]}:{row["symbol"]}')
    for name in ('worker_id','boot_id'):
        row.pop(name,None)
    return row


def replay_control(row):
    # 保留帶商品的快照及重置，純連線通知與 ACK 仍只計數。
    return (row.get('symbol') and row.get('channel') and
            row.get('event') in ('snapshot_begin','snapshot_error','session_end','disconnected',
                                 'book_gap','rest_error','rest_failure'))


def combine(sources, work, counts, policy=None):
    # 只對保留的原文重新分配連續正式序號，副本及控制訊息均列入守恆統計。
    decoder = Decoder()
    seq = 0
    reset = False
    with closing(sqlite3.connect(work)) as db, closing(stream(sources)) as rows:
        copies = Copies(db)
        for order, index, raw in rows:
            counts['read'] += 1
            reset |= bool(raw.pop('_history_gap', False))
            if counts['read'] % 8192 == 0:
                db.execute('DELETE FROM seen WHERE stamp < ?', (order-WINDOW_US,))
                db.commit()
            if counts['read'] % 250000 == 0:
                LOG.info('event=history_progress read=%d written=%d duplicates=%d', counts['read'], seq, counts['duplicates'])
            if raw['kind']=='event' and not replay_control(raw):
                counts['control'] += 1
                continue
            src = sources[index]
            parts = events(decoder, raw, counts)
            if not parts:
                counts['control'] += 1
                continue
            if raw['kind']!='event':
                observe(src,raw)
            counts['split_extra'] += len(parts) - 1
            for event in parts:
                if policy and raw['kind']!='event' and policy.duplicate(event, src, counts):
                    counts['duplicates'] += 1
                    continue
                row = copies.compare(event, index, seq+1, counts)
                if row is not None:
                    seq += 1
                    counts['written'] += 1
                    if policy:
                        policy.kept(event, row, seq)
                    if reset:
                        row['history_reset_before'] = True
                        reset = False
                    yield envelope(row, src, index, seq)
    if seq != counts['read'] + counts['split_extra'] - counts['control'] - counts['duplicates']:
        raise ValueError('input and output counts disagree')


def boundaries(sources):
    # 僅量度兩批實際收訊區間，靜默時間不等於可證明的缺筆數。
    pairs = []
    ordered = sorted(enumerate(sources), key=lambda item: item[1].info['first_us'])
    for (i, a), (j, b) in zip(ordered, ordered[1:]):
        left, right = a.info, b.info
        distance = right['first_us'] - min(left['last_us'], right['last_us'])
        feeds = {}
        for name in sorted(left.get('feeds', {}).keys() | right.get('feeds', {}).keys()):
            before, after = left.get('feeds', {}).get(name), right.get('feeds', {}).get(name)
            feeds[name] = after[0] - before[1] if before and after else None
        pairs.append(dict(left=i, right=j, overlap_us=max(0, -distance), separation_us=max(0, distance),
                          last_left_us=left['last_us'], first_right_us=right['first_us'], feed_distance_us=feeds))
    return pairs
