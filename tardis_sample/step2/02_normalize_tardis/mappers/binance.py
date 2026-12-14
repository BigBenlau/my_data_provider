#!/usr/bin/env python3
"""第 02 階段，重播 Binance 現貨及 USD-M 期貨並輸出 Tardis CSV。"""
import base64
from collections import Counter
from decimal import Decimal
import json
from common import BBO, TYPES, dec, encode, micros
from common.protocol import validate
from ..books.forks import Branches
from ..books.core import BookError, Side, invalid_payload

class Book:
    """單一 snapshot 世代的 Binance L2 狀態，包含快照前增量緩存及序號接合。"""
    def __init__(self,market,limit=20000):
        # 初始化兩邊訂單簿、緩存上限、最後更新序號與同步狀態。
        # last 未設定代表尚無快照，此時只累積帶接收時間及單位的增量。
        self.market=market; self.limit=limit; self.buffer=[]; self.bids=Side(True); self.asks=Side(False)
        self.branch = Branches(limit) if market=='binance-futures' else None
        self.last=None; self.synced=False; self.bounds=None
    def snapshot(self,d,local,unit):
        # 套用 REST 快照後重播已緩存 delta；記住快照邊界，避免把未知深度當成完整市場。
        self.last=int(d['lastUpdateId']); self.bids.apply(d['bids']); self.asks.apply(d['asks'])
        if not self.bids.values or not self.asks.values: raise BookError('empty_snapshot')
        self.bounds=(min(self.bids.values),max(self.asks.values))
        buffered,self.buffer=self.buffer,[]
        for update,received,u in buffered: self.update(update,received,u)
        # 用 lastUpdateId 當接合點；遇到空邊就拒絕快照，成功銜接才可回傳一檔。
        if self.branch:
            self.branch.released.clear()
            if self.branch.other is not None:
                raise BookError('unresolved_snapshot_branch')
        if self.synced:
            row = self.quote(micros(d['T'],unit) if 'T' in d else local,local)
            row['receive_time_fallback'] = 'T' not in d
            return row
    def update(self,d,local,unit):
        # 按 spot 的 U/u 或 futures 的 pu/u 驗證連續性，再套用 delta。
        # 過期更新跳過，缺口或超過快取上限會拋出 BookError 供上層停止該份簿。
        if self.last is None:
            self.buffer.append((d,local,unit))
            if len(self.buffer)>self.limit: raise BookError('buffer_overflow')
            return None
        u,U=int(d['u']),int(d['U'])
        if self.market=='binance':
            # 現貨丟棄已套用的增量，新批次必須涵蓋下一個更新序號。
            if u<=self.last: return None
            if U>self.last+1: raise BookError('sequence_gap')
        else:
            prev = int(d['pu'])
            if not self.synced and u<self.last: return None
            if self.synced and prev != self.last:
                if prev>self.last and prev!=self.branch.other:
                    raise BookError('sequence_gap')
                if u<=self.last and (not self.branch.history or u<=self.branch.history[0][0]):
                    return None
                return self.branch.alternative(self,d,prev,u)
            if self.synced and u<=self.last: return None
            if not self.synced:
                # 期貨首筆先接合快照；之後以 pu 銜接上一筆 u。
                if not (U<=self.last<=u or int(d['pu'])==self.last): raise BookError('snapshot_overlap')
        if self.branch:
            self.branch.apply(self,d,u)
        else:
            self.bids.apply(d['b']); self.asks.apply(d['a']); self.last=u
        self.synced=True
        row = self.quote(micros(d['E'],unit),local)
        if self.branch and self.branch.other is not None:
            self.branch.pending.append(row)
            return self.branch.resolve(self)
        return row
    def quote(self,t,local):
        # 僅從已知有效買賣盤產生 BBO；交叉盤或價格越界時報錯。
        # 以快照涵蓋的最差價為可信邊界，最佳價落在界外就無法推知真正的一檔。
        bid,bq=self.bids.best(); ask,aq=self.asks.best()
        if bid>=ask: raise BookError('crossed_book')
        if bid<self.bounds[0] or ask>self.bounds[1]: raise BookError('snapshot_coverage')
        return dict(zip(BBO,(aq,ask,bid,bq)),timestamp=t,local_timestamp=local)


class BookEngine:
    """離線重播同一個 WS session 的目前與候選快照，完成接合才換代。"""
    def __init__(self,market,limit=20000):
        # 建立目前／候選 book 容器與最近一次序號問題紀錄。
        # current 供現行報價，pending 在等待新快照接合期間獨立維護。
        self.market=market; self.limit=limit; self.current=None; self.pending=None; self.generation=None
        self.issue=None; self.request_started_us=0; self.snapshot_seq=None
    def begin(self,generation):
        # 啟動指定 generation 的候選快照，保留仍有效的目前 book。
        # generation 將請求與稍後回應配對，避免遲到的舊快照覆寫新候選。
        self.pending=Book(self.market,self.limit); self.generation=generation
    def joins_candidate(self, low, high, prev, received):
        # 候選快照的首筆依原生區間判斷，不能被仍停在缺口前方的舊簿攔截。
        candidate = self.pending
        if not candidate or candidate.last is None or received < self.request_started_us:
            return False
        anchor = candidate.last
        if prev is None:
            return low<=anchor+1<=high
        return high>=anchor and (prev==anchor or low<=anchor)

    def promote(self,row):
        # 候選 book 同步成功後才取代目前 book，避免快照更新造成假空窗。
        # 回傳新簿接合時的那一列，後續增量會直接套用到新的 current。
        if self.pending and self.current and self.pending.synced and self.pending.last<self.current.last:
            self.pending=None
            self.issue='stale_candidate'
            return None
        if self.pending and self.pending.synced and not (self.pending.branch and self.pending.branch.other is not None):
            self.current,self.pending=self.pending,None
            return row
    def snapshot(self,d,local,unit,generation):
        # 只接受相符 generation 的快照；候選失敗不破壞目前有效 book。
        # 遲到回應跳過，有效世代交給候選簿重播緩存增量。
        if self.pending is None or generation!=self.generation: return None
        try: return self.promote(self.pending.snapshot(d,local,unit))
        except BookError:
            self.pending=None; raise
    def update(self,d,local,unit):
        # 同時更新目前與候選 book；記錄無效原因，必要時停止可信 BBO 輸出。
        self.issue=None; row=None; promoted=None
        if self.current:
            try: row=self.current.update(d,local,unit)
            except BookError as e: self.issue=str(e); self.current=None
        if self.pending and local>=self.request_started_us:
            try: promoted=self.promote(self.pending.update(d,local,unit))
            except BookError as e: self.issue=str(e); self.pending=None
        # 優先回傳剛接合的新報價，否則回傳仍有效的現行簿結果。
        return promoted or row

class TradeVersions:
    """以磁碟保存不同成交內容與首次出處，可跨兩個交接 worker 的重播狀態共用。"""
    fields = ('timestamp','side','price','amount')

    def __init__(self, db):
        # 交接時各側可各輸出相同版本一次，由既有 CSV 合併規則選擇接收時間。
        self.db = db
        db.execute('CREATE TABLE IF NOT EXISTS trade_origins(path TEXT UNIQUE,run_id TEXT)')
        db.execute('CREATE TABLE IF NOT EXISTS trade_versions(market,symbol,id,content,origin INTEGER,seq INTEGER,'
                   'scope INTEGER,PRIMARY KEY(market,symbol,id,content)) WITHOUT ROWID')
        self.origin, self.scope, self.warn = None, 0, None

    def bind(self, root, run_id, scope, warn):
        # 同一個 run 只保存一次路徑與身分，數百萬筆成交只需保存整數外鍵。
        path = str(root)
        self.db.execute('INSERT OR IGNORE INTO trade_origins VALUES(?,?)',(path,run_id))
        self.origin = self.db.execute('SELECT rowid FROM trade_origins WHERE path=?',(path,)).fetchone()[0]
        self.scope, self.warn = int(scope), warn

    def detail(self, content, origin, seq):
        # 品質報告保留衝突兩側的原始序號與 run，可逐筆查回 JSONL。
        row = self.db.execute('SELECT path,run_id FROM trade_origins WHERE rowid=?',(origin,)).fetchone()
        return dict(run=row[0],run_id=row[1],seq=seq,values=dict(zip(self.fields,json.loads(content))))

    def accept(self, record, row, issues):
        # 相同 ID 僅在事件時間、方向及標準化價量全部相同時判作副本。
        key = record['exchange'],record['symbol'],row['id']
        content = json.dumps([row[k] if k in ('timestamp','side') else encode(row[k]) for k in self.fields],separators=(',',':'))
        seq = record.get('seq')
        found = self.db.execute('SELECT scope FROM trade_versions WHERE market=? AND symbol=? AND id=? AND content=?',
                                (*key,content)).fetchone()
        if found:
            if found[0] == self.scope:
                issues['duplicate_trades'] += 1
                return False
            self.db.execute('UPDATE trade_versions SET scope=? WHERE market=? AND symbol=? AND id=? AND content=?',
                            (self.scope,*key,content))
            return True
        prior = self.db.execute('SELECT content,origin,seq FROM trade_versions WHERE market=? AND symbol=? AND id=? LIMIT 1',key).fetchone()
        self.db.execute('INSERT INTO trade_versions VALUES(?,?,?,?,?,?,?)',(*key,content,self.origin,seq,self.scope))
        if prior:
            issues['trade_id_conflict'] += 1
            if self.warn:
                before, after = self.detail(*prior), self.detail(content,self.origin,seq)
                changed = [k for k in self.fields if before['values'][k] != after['values'][k]]
                self.warn(dict(reason='trade_id_conflict',run=after['run'],exchange=key[0],symbol=key[1],trade_id=key[2],
                               changed_fields=changed,previous=before,current=after))
        return True


class Mapper:
    """依固定 Tardis 規則維護每個市場／商品的 book、ticker 與交易去重狀態。"""
    family = 'binance'
    types = TYPES
    spot_channels = frozenset(('trade', 'bookTicker', 'depth', 'depthSnapshot'))
    channels = {'binance': spot_channels,
                'binance-futures': spot_channels | {'forceOrder', 'ticker', 'markPrice@1s', 'openInterest'}}
    limitations = ()
    def __init__(self,db):
        # 建立磁碟 SQLite trade ID 索引與可重置的行情狀態，控制長期重播記憶體用量。
        self.db = db
        self.trades = TradeVersions(db)
        # 每個重播 worker 獨享解碼器，保留十進位精度及舊式位元組編碼判斷。
        self.decode_text = json.JSONDecoder(parse_float=Decimal).decode
        self.books={};self.tickers={};self.sessions={};self.previous_bbo={};self.issues=Counter()
        self.depth_history={}
        db.execute('''CREATE TABLE IF NOT EXISTS depth_history (market, symbol, slot INTEGER, serial INTEGER, received INTEGER,
                   unit TEXT, update_id TEXT, raw, encoded INTEGER, wrapped INTEGER,
                   PRIMARY KEY(market,symbol,slot)) WITHOUT ROWID''')
        db.execute('DELETE FROM depth_history')
    def reset(self):
        # 跨 run 重置 book／ticker/session，但保留跨 run 的交易 ID 去重索引。
        self.books.clear();self.tickers.clear();self.sessions.clear();self.previous_bbo.clear()
        # 缺口兩側須各自暖機，成交去重則繼續使用同一份 SQLite 資料表。
        if self.depth_history:
            self.db.execute('DELETE FROM depth_history')
            self.depth_history.clear()
    def invalidate_source(self, market, symbol, channel):
        # 成交及獨立一檔不使用深度狀態；多來源 ticker 與深度快照各自暖機。
        if channel.startswith('depth'):
            for pair in list(self.books):
                if pair[0] == market and (not symbol or pair[1] == symbol):
                    self.books.pop(pair)
                    self.sessions.pop(pair, None)
                    self.previous_bbo.pop(pair, None)
                    self.depth_history.pop(pair, None)
                    self.db.execute('DELETE FROM depth_history WHERE market=? AND symbol=?',pair)
        if channel in ('ticker','markPrice@1s','openInterest'):
            for pair in list(self.tickers):
                if pair[0] == market and (not symbol or pair[1] == symbol):
                    self.tickers.pop(pair)

    def depth_engine(self, record):
        # 每次 session 變更都捨棄舊訂單簿；記憶體只保留每個商品的目前狀態。
        if not record['channel'].startswith('depth'):
            return None
        pair = record['exchange'], record['symbol']
        # 以市場與商品找簿，換線時同步清除上一條線的最佳價比較基準。
        if self.sessions.get(pair) != record['session']:
            self.books[pair] = BookEngine(pair[0])
            self.sessions[pair] = record['session']
            self.previous_bbo.pop(pair, None)
            if self.depth_history.pop(pair, None) is not None:
                self.db.execute('DELETE FROM depth_history WHERE market=? AND symbol=?', pair)
            if record.get('legacy_schema'):
                self.books[pair].begin(-1)
        return self.books[pair]

    def lifecycle(self, record, engine):
        # 控制事件只改變可信狀態；斷線或快照缺口期間不產生合併後的行情列。
        pair = record['exchange'], record['symbol']
        event, channel = record['event'], record['channel']
        # 快照開始建立候選；連線結束清空對應的簿或衍生品狀態，等待下一筆來源資料。
        if engine is not None:
            if event == 'snapshot_begin':
                engine.begin(record['generation'])
            elif event in ('session_end', 'disconnected', 'book_gap'):
                self.books[pair] = BookEngine(pair[0])
                self.previous_bbo.pop(pair, None)
                if record.get('legacy_schema'):
                    self.books[pair].begin(-1)
            elif event == 'snapshot_error' and record.get('generation',engine.generation)==engine.generation:
                engine.pending = None
        if channel in ('ticker', 'markPrice@1s', 'openInterest'):
            if event in ('session_end', 'disconnected', 'rest_error', 'rest_failure'):
                self.tickers.pop(pair, None)

    def trade(self, record, data):
        # 僅在第 02 階段過濾指定成交類別，並以市場、商品及成交 ID 去重。
        if data.get('X') in ('INSURANCE_FUND', 'ADL', 'NA'):
            self.issues['off_book_trades'] += 1
            return None
        tid = str(data['t'])
        row = dict(id=tid, side='sell' if data['m'] else 'buy', price=dec(data['p']),
                   amount=dec(data['q']), timestamp=micros(data['T'], record.get('time_unit', 'ms')))
        return row if self.trades.accept(record,row,self.issues) else None

    def quote(self, record, data, engine):
        # 對應上游深度一檔、間隔零的輸出條件；本地另保留嚴格接合檢查。
        local, unit = record['local_timestamp'], record.get('time_unit', 'ms')
        if record.get('snapshot_protocol')=='control' and record['channel']=='depthSnapshot':
            if not engine.pending or record.get('generation')!=engine.generation:
                raise ValueError('missing or mismatched snapshot_begin')
        elif record.get('merged') and not self.merged_depth(record, data, engine):
            return None
        if record['channel'] == 'depthSnapshot':
            row = engine.snapshot(data, local, unit, record['generation'])
        else:
            row = engine.update(data, local, unit)
            if engine.issue:
                self.issues[engine.issue] += 1
        # 通過驗證後按原主鏈順序逐列比較，包含等待匯合期間的多次變動。
        if not row:
            return None
        branch = engine.current.branch
        candidates = [row]
        if branch and branch.released:
            candidates = branch.released + candidates
            branch.released = []
        pair = record['exchange'], record['symbol']
        result = []
        for item in candidates:
            state = tuple(item[k] for k in BBO)
            if state != self.previous_bbo.get(pair):
                self.previous_bbo[pair] = state
                result.append(item)
        return result

    def merged_depth(self, record, data, engine):
        # 以磁碟環形索引保留原文，避免每商品在記憶體常駐兩萬份已解碼深度。
        pair = record['exchange'], record['symbol']
        serial = self.depth_history.get(pair, 0)
        if record['channel'] != 'depthSnapshot':
            self.db.execute('INSERT OR REPLACE INTO depth_history VALUES (?,?,?,?,?,?,?,?,?,?)',
                            (*pair, serial % engine.limit, serial, record['local_timestamp'], record.get('time_unit', 'ms'),
                             str(data['u']), record['raw'], record.get('encoding') == 'base64', record['kind'] == 'ws'))
            self.depth_history[pair] = serial + 1
            return True
        # 快照以 request_started_us 找回候選所需的增量，歷史被覆寫時記錄超限。
        started = record['request_started_us']
        if serial >= engine.limit:
            oldest = self.db.execute('SELECT received FROM depth_history WHERE market=? AND symbol=? AND slot=?',
                                     (*pair, serial % engine.limit)).fetchone()[0]
            if oldest > started:
                # 只清未裝入快照的暫存。過舊請求不能廢棄已就緒的候選。
                if engine.pending and engine.pending.last is None:
                    engine.pending = None
                self.issues['merged_snapshot_history_overflow'] += 1
                return
        if (started < engine.request_started_us or
                engine.pending and engine.pending.last is not None and int(data['lastUpdateId'])<engine.pending.last or
                engine.current and int(data['lastUpdateId'])<engine.current.last and started==engine.request_started_us):
            self.issues['stale_snapshot'] += 1
            return False
        engine.request_started_us = started
        engine.snapshot_seq = record.get('seq')
        engine.begin(record['generation'])
        engine.pending.buffer = self.snapshot_updates(pair, started)
        return True

    def snapshot_updates(self, pair, started):
        # 只排序符合請求時間的輕量序號；同 u 沿用提交順序，一次還原一筆原文。
        entries = self.db.execute('SELECT update_id,serial,slot FROM depth_history '
                                  'WHERE market=? AND symbol=? AND received>=?', (*pair, started))
        # u 在 SQLite 內是字串；比較前先轉整數，避免把 100 排在 99 前面。
        order = sorted((int(update), serial, slot) for update, serial, slot in entries)
        for _, _, slot in order:
            raw, encoded, wrapped, local, unit = self.db.execute(
                'SELECT raw,encoded,wrapped,received,unit FROM depth_history WHERE market=? AND symbol=? AND slot=?',
                (*pair, slot)).fetchone()
            payload = json.loads(base64.b64decode(raw) if encoded else raw, parse_float=Decimal)
            yield payload['data'] if wrapped else payload, local, unit

    def ticker(self, record, data):
        # 合併衍生品欄位，未知值保持空白；OI 不可直接替換行情事件時間。
        pair = record['exchange'], record['symbol']
        channel, unit = record['channel'], record.get('time_unit', 'ms')
        state = self.tickers.setdefault(pair, {})
        updates = {}
        if channel == 'ticker':
            updates['last_price'] = dec(data['c'])
        elif channel == 'openInterest':
            updates['open_interest'] = dec(data['openInterest'])
        else:
            updates['mark_price'] = dec(data['p'])
            if 'i' in data:
                updates['index_price'] = dec(data['i'])
            if data.get('r', '') != '' and data.get('T', 0) != 0:
                updates.update(funding_rate=dec(data['r']), funding_timestamp=micros(data['T'], 'ms'))
        # ticker 提供最新價、markPrice 提供標記價等欄位，OI 只更新未平倉量；欄位變更才回傳整列。
        if channel != 'openInterest':
            stamp = micros(data['E'], unit)
            if stamp>=state.get('timestamp',0):
                state['receive_time_fallback'] = False
            state['timestamp'] = max(state.get('timestamp', 0),stamp)
        changed = any(state.get(k) != value for k, value in updates.items())
        state.update(updates)
        if changed:
            if 'timestamp' not in state:
                state.update(timestamp=record['local_timestamp'],receive_time_fallback=True)
            return dict(state)
        return None

    def map_payload(self, record, data, engine):
        # 按原生 channel 分派固定映射規則；價格與數量始終使用 Decimal。
        channel, unit = record['channel'], record.get('time_unit', 'ms')
        if channel == 'trade':
            return 'trades', self.trade(record, data)
        # bookTicker 使用原生一檔，quotes 來自深度簿；清算只接受 FILLED。
        if channel == 'bookTicker':
            timestamp = micros(data['E'], unit) if 'E' in data else record['local_timestamp']
            return 'book_ticker', dict(ask_amount=data['A'], ask_price=data['a'], bid_price=data['b'],
                                       bid_amount=data['B'], timestamp=timestamp, receive_time_fallback='E' not in data)
        if engine is not None:
            return 'quotes', self.quote(record, data, engine)
        if channel == 'forceOrder':
            order = data['o']
            if order['X'] == 'FILLED':
                # 使用委託價格 p 與累計成交量 z，不能替換為平均成交價或原始委託量。
                return 'liquidations', dict(id=None, side=order['S'].lower(), price=dec(order['p']),
                                            amount=dec(order['z']), timestamp=micros(order['T'], unit))
        if channel in ('ticker', 'markPrice@1s', 'openInterest'):
            return 'derivative_ticker', self.ticker(record, data)
        return None, None

    def consume(self, record):
        # 按原始接收順序重播，將協議解碼、生命週期與各類映射分開處理。
        # 先辨認封裝與來源，再補上市場、商品和接收時間，回傳帶目標表名的列。
        if record.get('legacy_schema') and record['kind'] in ('message', 'data'):
            kind = 'rest' if record['channel'] in ('depthSnapshot', 'openInterest') else 'ws'
            record = dict(record, kind=kind, generation=-1)
        market, symbol, channel = record['exchange'], record['symbol'], record['channel']
        # 完整增量深度可帶訂閱頻率；部分深度及其他行情不能重設訂單簿或產生跨市場的列。
        source = 'depth' if channel.startswith('depth@') else channel
        if not symbol or source not in self.channels.get(market, ()):
            return []
        engine = self.depth_engine(record)
        if record['kind'] == 'event':
            self.lifecycle(record, engine)
            return []
        if record['kind'] not in ('ws', 'rest'):
            return []
        try:
            raw = base64.b64decode(record['raw']) if record.get('encoding') == 'base64' else record['raw']
            data = self.decode_text(raw) if isinstance(raw,str) else json.loads(raw, parse_float=Decimal)
            if record['kind'] == 'ws':
                if not isinstance(data, dict) or data.get('stream') != f'{symbol.lower()}@{channel}':
                    return []
                data = data['data']
            data = validate(data, channel, symbol, normalize_book_ticker=True)
            defer = getattr(self,'defer_depth',None)
            if defer and source=='depth' and record['kind']=='ws' and defer(record,data,engine):
                return []
            target, row = self.map_payload(record, data, engine)
            if row is not None:
                return [(target, dict(item, exchange=market, symbol=symbol,
                                      local_timestamp=item.get('local_timestamp', record['local_timestamp'])))
                        for item in (row if target=='quotes' else [row])]
        except BookError as exc:
            self.issues[str(exc)] += 1
        except (ValueError, TypeError, KeyError) as exc:
            invalid_payload(self, record, exc)
        return []
