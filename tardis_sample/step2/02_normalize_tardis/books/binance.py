"""已開始同步的 Binance 深度鏈遇到前序缺口時保留原文，等兩路副本的前序到齊。"""
import json


class BinanceBooks:
    def __init__(self, mapper, reader):
        # 快照世代及請求時間仍由 mapper 維護，暫存只攔會破壞已有簿的超前 delta。
        self.mapper,self.reader,self.db = mapper,reader,mapper.db
        self.waiting = {}
        self.deferred = False
        self.branches = {}
        mapper.defer_depth = self.defer
        self.db.execute('CREATE TEMP TABLE IF NOT EXISTS binance_gaps(market,symbol,seq INTEGER PRIMARY KEY,'
                        'first_u INTEGER,last_u INTEGER,prev_u INTEGER,name,line,record,received)')
        self.db.execute('CREATE INDEX IF NOT EXISTS binance_edges ON binance_gaps(market,symbol,prev_u,first_u,last_u)')

    def book(self, pair):
        # 以正在發布的簿為準；只有尚未發布時才以已安裝的候選快照為錨點。
        engine = self.mapper.books.get(pair)
        return (engine.current or engine.pending) if engine else None

    def consume(self, record):
        # 保持 REST、控制訊息及其他 channel 的提交次序，只將可辨識為超前的增量暫存。
        pair = record['exchange'],record['symbol']
        channel = record['channel']
        if not channel.startswith('depth'):
            yield from self.mapper.consume(record)
            return
        if (pair in self.waiting and (record.get('session')!=self.mapper.sessions.get(pair) or
                record.get('event') in ('book_gap','session_end','disconnected'))):
            self.discard(pair,'depth session or gap boundary')
        before = self.book(pair)
        current = before if before and before.synced else None
        self.deferred = False
        yield from self.mapper.consume(record)
        if self.deferred:
            # 同一錨點又多了一筆不可接合的原文，不重掃整張候查表。
            return
        self.recovered(pair,current,record)
        self.check_branch(pair,before,record)
        if pair in self.waiting:
            yield from self.drain(pair)

    def recovered(self, pair, before, record, bridge_seq=None):
        # 新簿獨立接通才結案被跨過的舊增量，保留缺口，不把新快照當作補齊舊行情。
        engine = self.mapper.books.get(pair)
        if not engine or not engine.current or engine.current is before:
            return
        if not engine.current.synced or pair not in self.waiting:
            return
        where = 'market=? AND symbol=? AND last_u<=?'
        args = (*pair,engine.current.last)
        span = self.db.execute('SELECT min(seq),max(seq),min(received),max(received),count(*) FROM binance_gaps WHERE '
                               +where,args).fetchone()
        if not span[-1]:
            if bridge_seq is None:
                return
            # 唯一超前增量剛好接上新快照時，它已從待查表取出，仍須留下跨越斷點的證據。
            span = (bridge_seq,bridge_seq,record['local_timestamp'],record['local_timestamp'],1)
        self.reader.issue('depth restored from snapshot',invalidate=False,exchange=pair[0],symbol=pair[1],
                          channel='depth',first_seq=span[0],last_seq=span[1],first_us=span[2],last_us=span[3],
                          records=span[4],before_u=self.waiting[pair],after_u=engine.current.last,
                          snapshot_seq=engine.snapshot_seq,generation=engine.generation,
                          recovery_seq=record.get('seq'),recovery_us=record['local_timestamp'])
        self.mapper.issues['snapshot_recovery'] += 1
        self.db.execute('DELETE FROM binance_gaps WHERE '+where,args)

    def check_branch(self, pair, before, record):
        # 待證分支被截斷或失效時記錄受影響原文範圍，恢復需由新快照接合。
        book = self.book(pair)
        if pair in self.branches and book is not before:
            self.report_branch(pair)
        if book and book.branch and book.branch.other is not None:
            self.branches.setdefault(pair,(record.get('seq'),book.branch.parent,record.get('session')))
        else:
            self.branches.pop(pair,None)

    def report_branch(self, pair):
        # 留下主鏈前序、連線及原始序號範圍。
        seq,parent,session = self.branches.pop(pair)
        self.reader.issue('unverified depth branch',invalidate=False,exchange=pair[0],symbol=pair[1],
                          channel='depth',session=session,first_seq=seq,last_seq=self.reader.at[2],before_u=parent)
        self.mapper.issues['unverified_branch'] += 1

    def defer(self, record, data, engine):
        # 沿用 mapper 已驗證的原生內文，一筆大深度更新只需解碼一次。
        pair = record['exchange'],record['symbol']
        book = engine.current or engine.pending
        if book is None or book.last is None:
            return False
        low,high = int(data['U']),int(data['u'])
        prev = int(data['pu']) if pair[0]=='binance-futures' else None
        ahead = low>book.last+1 if prev is None else prev>book.last and (book.synced or low>book.last)
        if book.branch and book.branch.other == prev:
            return False
        if engine.joins_candidate(low,high,prev,record['local_timestamp']):
            return False
        if ahead and high>book.last:
            name,line,seq = self.reader.at
            self.db.execute('INSERT INTO binance_gaps VALUES(?,?,?,?,?,?,?,?,?,?)',
                            (*pair,seq,low,high,prev,name,line,json.dumps(record),record['local_timestamp']))
            self.waiting.setdefault(pair,book.last)
            self.deferred = True
            return True
        return False

    def drain(self, pair):
        # 期貨核對 pu，現貨核對 U/u 區間，最後由原 mapper 再驗數值與簿邊界。
        previous = self.reader.at
        where = 'market=? AND symbol=?'
        try:
            while (book:=self.book(pair)) and book.last is not None:
                if pair[0]=='binance':
                    chain, args = 'first_u<=? AND last_u>=?',(book.last+1,book.last+1)
                elif book.synced:
                    chain, args = 'prev_u IN (?,?) AND last_u>prev_u',(book.last,book.branch.other)
                else:
                    chain, args = '(prev_u=? OR first_u<=?) AND last_u>=?',(book.last,book.last,book.last)
                engine = self.mapper.books[pair]
                if engine.pending is book:
                    chain = f'received>=? AND ({chain})'
                    args = (engine.request_started_us,*args)
                elif engine.pending and engine.pending.last is not None:
                    # 請求期間已暫存的超前增量也能先接候選；只取本請求之後的原文。
                    anchor = engine.pending.last
                    test = ('first_u<=? AND last_u>=?' if pair[0]=='binance'
                            else '(prev_u=? OR first_u<=?) AND last_u>=?')
                    chain = f'(({chain}) OR (received>=? AND {test}))'
                    args += (engine.request_started_us,)+((anchor+1,)*2 if pair[0]=='binance' else (anchor,)*3)
                row = self.db.execute('SELECT name,line,seq,record FROM binance_gaps WHERE '+where+' AND '+chain+
                                      ' ORDER BY last_u,seq LIMIT 1',(*pair,*args)).fetchone()
                if row is None:
                    break
                self.reader.at = row[:3]
                self.db.execute('DELETE FROM binance_gaps WHERE seq=?',(row[2],))
                record = json.loads(row[3])
                current = engine.current
                self.deferred = False
                yield from self.mapper.consume(record)
                if self.deferred:
                    break
                self.recovered(pair,current,record,row[2])
                self.check_branch(pair,book,record)
                self.mapper.issues['replayed_buffered_depth'] += 1
        finally:
            self.reader.at = previous
        if not self.db.execute('SELECT 1 FROM binance_gaps WHERE '+where+' LIMIT 1',pair).fetchone():
            self.waiting.pop(pair,None)

    def discard(self, pair, reason):
        # 不能銜接的鏈明列來源、原始序號與數量，保留輸入供補錄後重跑。
        where = 'market=? AND symbol=?'
        first,last,n = self.db.execute('SELECT min(seq),max(seq),count(*) FROM binance_gaps WHERE '+where,pair).fetchone()
        if n:
            self.reader.issue(reason,invalidate=False,exchange=pair[0],symbol=pair[1],channel='depth',
                              first_seq=first,last_seq=last,records=n)
            self.mapper.issues['sequence_gap'] += 1
            self.db.execute('DELETE FROM binance_gaps WHERE '+where,pair)
        self.waiting.pop(pair,None)

    def invalidate(self, market, symbol, channel):
        # 成交或 ticker 的缺檔不影響深度鏈。
        if channel.startswith('depth'):
            for pair in list(self.branches):
                if pair[0]==market and (not symbol or pair[1]==symbol):
                    self.report_branch(pair)
            for pair in list(self.waiting):
                if pair[0]==market and (not symbol or pair[1]==symbol):
                    self.discard(pair,'missing depth source')
        self.mapper.invalidate_source(market,symbol,channel)

    def reset(self):
        # 全域缺口及每個 run 的末端形成不可跨越的來源邊界。
        for pair in list(self.waiting):
            self.discard(pair,'unresolved pending depth')
        for pair in list(self.branches):
            self.report_branch(pair)
        self.mapper.reset()
