"""正規化按原 seq 讀取，在磁碟暫存尚未能與快照銜接的原生深度增量。"""
import json

from common.protocol import classify, decode


def book_message(record):
    # 只接管能辨識快照邊界的來源；Binance 的 REST 世代由其專用 mapper 處理。
    market, symbol, channel = (record[k] for k in ('exchange','symbol','channel'))
    if record['kind'] not in ('ws','message','data') or channel not in ('orderbook.50','orderbook.1','books','level2_batch'):
        return
    obj = decode(record)
    if classify(record,obj)[0] != 'data':
        return
    session = record.get('session') or ''
    if channel.startswith('orderbook.'):
        data = obj['data']
        if data['s'] != symbol or obj['type'] not in ('snapshot','delta'):
            return
        snapshot, stamp, number, previous = obj['type']=='snapshot', int(obj['ts'])*1000, int(data['u']), None
    elif channel == 'books':
        if len(obj['data']) != 1 or obj['action'] not in ('snapshot','update'):
            return
        data = obj['data'][0]
        snapshot, stamp, number = obj['action']=='snapshot', int(data['ts'])*1000, int(data['seqId'])
        previous = None if snapshot else int(data['prevSeqId'])
    else:
        from ..mappers.coinbase import iso_time
        if obj['type'] not in ('snapshot','l2update'):
            return
        session = record.get('source_session') or session
        snapshot = obj['type']=='snapshot'
        stamp = iso_time(obj.get('time'))
        stamp = record['local_timestamp'] if stamp is None or stamp < 0 else stamp
        number, previous = record['seq'], None
    return (market,symbol,channel,session), snapshot, stamp, number, previous


class PendingBooks:
    def __init__(self, mapper, reader):
        # 每個 run 獨立暫存；資料庫的既有批次提交也涵蓋等待中的增量。
        self.mapper, self.reader, self.db = mapper, reader, mapper.db
        self.waiting = set()
        self.sessions = {}
        self.db.execute('CREATE TEMP TABLE IF NOT EXISTS pending_books (market,symbol,channel,session,'
                        'seq INTEGER, stamp INTEGER, number INTEGER, previous INTEGER, payload TEXT)')
        self.db.execute('CREATE INDEX IF NOT EXISTS pending_source ON pending_books(market,symbol,channel,session,stamp,number)')

    def state(self, key):
        # 從實際建成的簿取進度，無效快照或上游重置不會意外開放待處理列。
        state = self.mapper.channels.get(key[:3], {})
        if key[2] == 'orderbook.1':
            return (state['timestamp'],None) if 'ask' in state else None
        book = self.mapper.source_book(key[:3],key[3]) if key[2] == 'level2_batch' else state.get('book')
        return (book.timestamp,book.sequence) if book and book.ready else None

    def consume(self, record):
        # 同一封包多個 OKX 更新按原生次序處理，reset 或換線中止上一世代待接的依賴。
        channel = record['channel']
        if channel not in ('orderbook.50','orderbook.1','books','level2_batch'):
            yield from self.mapper.consume(record)
            return
        feed = record['exchange'],record['symbol'],channel
        session = record.get('session')
        if (feed in self.sessions and self.sessions[feed]!=session or
                record.get('kind')=='event' and record.get('event') in ('disconnected','session_end','book_gap')):
            self.invalidate(*feed)
        self.sessions[feed] = session
        if channel=='books' and record['kind'] in ('ws','message','data'):
            try:
                obj = decode(record)
            except (ValueError,TypeError,KeyError,AttributeError):
                obj = {}
            if isinstance(obj,dict) and isinstance(obj.get('data'),list) and len(obj['data'])>1:
                for item in obj['data']:
                    yield from self.consume_one(dict(record,encoding='utf8',raw=json.dumps(dict(obj,data=[item]),default=str)))
                return
        yield from self.consume_one(record)

    def consume_one(self, record):
        # 真實缺少起點時先排隊。其餘記錄交回原有驗證、價格、觸發及接收時間規則。
        try:
            message = book_message(record)
        except (TypeError,ValueError,KeyError,IndexError,AttributeError):
            message = None
        if message is None:
            yield from self.mapper.consume(record)
            return
        key, snapshot, stamp, number, previous = message
        state = self.state(key)
        if self.mapper.sessions.get(key[:3], record.get('session')) != record.get('session'):
            state = None
        gap = state and previous is not None and previous != state[1] and stamp >= state[0] and number != state[1]
        if not snapshot and (state is None or gap):
            self.db.execute('INSERT INTO pending_books VALUES (?,?,?,?,?,?,?,?,?)',
                            (*key,record['seq'],stamp,number,previous,json.dumps(record)))
            self.waiting.add(key[:3])
            self.mapper.issues['depth_before_snapshot' if state is None else 'sequence_gap'] += 1
            return
        yield from self.mapper.consume(record)
        if key[:3] in self.waiting and self.state(key):
            yield from self.drain(key,snapshot,stamp,number)

    def drain(self, key, snapshot, stamp, number):
        # 僅重放同來源內可銜接的增量；OKX 以 prevSeqId 接合，允許維護時序號倒退。
        where = 'market=? AND symbol=? AND channel=? AND session=?'
        if snapshot:
            obsolete = 'stamp<?'
            args = (*key,stamp)
            if key[2].startswith('orderbook.'):
                obsolete += ' OR number<=?'
                args += (number,)
            self.discard(where+' AND ('+obsolete+')',args,'snapshot covers or postdates pending depth')
        while (state := self.state(key)):
            chain = ' AND previous=?' if key[2] == 'books' else ''
            args = (*key,state[0],state[1]) if chain else (*key,state[0])
            row = self.db.execute('SELECT rowid,payload FROM pending_books WHERE '+where+
                                  ' AND stamp>=?'+chain+' ORDER BY stamp,number,seq LIMIT 1',args).fetchone()
            if row is None:
                break
            self.db.execute('DELETE FROM pending_books WHERE rowid=?',(row[0],))
            yield from self.mapper.consume(json.loads(row[1]))
            self.mapper.issues['replayed_buffered_depth'] += 1
        if not self.db.execute('SELECT 1 FROM pending_books WHERE market=? AND symbol=? AND channel=? LIMIT 1',key[:3]).fetchone():
            self.waiting.discard(key[:3])

    def discard(self, where, args, reason):
        # 不能從新快照倒推先前行情；將不可重建的範圍連同商品、頻道保留在報告。
        query = ('SELECT market,symbol,channel,min(seq),max(seq),count(*) FROM pending_books WHERE '+where+
                 ' GROUP BY market,symbol,channel')
        for market,symbol,channel,first,last,count in self.db.execute(query,args):
            self.reader.issue(reason,invalidate=False,exchange=market,symbol=symbol,channel=channel,
                              first_seq=first,last_seq=last,records=count)
        self.db.execute('DELETE FROM pending_books WHERE '+where,args)

    def invalidate(self, market, symbol, channel):
        # 訂單簿來源有缺口時，只放棄該來源尚待銜接的增量。
        for key in list(self.waiting):
            if key[0]==market and key[2]==channel and (not symbol or key[1]==symbol):
                self.discard('market=? AND symbol=? AND channel=?',key,'gap in pending depth')
                self.waiting.discard(key)
        self.mapper.invalidate_source(market,symbol,channel)

    def reset(self):
        # 跨 run 或無法歸屬的缺口形成硬邊界，其他 run 的快照不得接續。
        if self.waiting:
            self.discard('1',(), 'unresolved pending depth')
            self.waiting.clear()
        self.sessions.clear()
        self.mapper.reset()
