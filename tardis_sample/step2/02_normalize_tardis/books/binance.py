"""已開始同步的 Binance 深度鏈遇到前序缺口時保留原文，等兩路副本的前序到齊。"""
import json


class BinanceBooks:
    def __init__(self, mapper, reader):
        # 快照世代及請求時間仍由 mapper 維護，暫存只攔會破壞已有簿的超前 delta。
        self.mapper,self.reader,self.db = mapper,reader,mapper.db
        self.waiting = set()
        self.branches = {}
        mapper.defer_depth = self.defer
        self.db.execute('CREATE TEMP TABLE IF NOT EXISTS binance_gaps(market,symbol,seq INTEGER PRIMARY KEY,'
                        'first_u INTEGER,last_u INTEGER,prev_u INTEGER,name,line,record)')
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
        yield from self.mapper.consume(record)
        self.check_branch(pair,before,record)
        if pair in self.waiting:
            yield from self.drain(pair)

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
        if ahead and high>book.last:
            name,line,seq = self.reader.at
            self.db.execute('INSERT INTO binance_gaps VALUES(?,?,?,?,?,?,?,?,?)',
                            (*pair,seq,low,high,prev,name,line,json.dumps(record)))
            self.waiting.add(pair)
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
                row = self.db.execute('SELECT name,line,seq,record FROM binance_gaps WHERE '+where+' AND '+chain+
                                      ' ORDER BY last_u,seq LIMIT 1',(*pair,*args)).fetchone()
                if row is None:
                    break
                self.reader.at = row[:3]
                self.db.execute('DELETE FROM binance_gaps WHERE seq=?',(row[2],))
                record = json.loads(row[3])
                yield from self.mapper.consume(record)
                self.check_branch(pair,book,record)
                self.mapper.issues['replayed_buffered_depth'] += 1
        finally:
            self.reader.at = previous
        if not self.db.execute('SELECT 1 FROM binance_gaps WHERE '+where+' LIMIT 1',pair).fetchone():
            self.waiting.discard(pair)

    def discard(self, pair, reason):
        # 不能銜接的鏈明列來源、原始序號與數量，保留輸入供補錄後重跑。
        where = 'market=? AND symbol=?'
        first,last,n = self.db.execute('SELECT min(seq),max(seq),count(*) FROM binance_gaps WHERE '+where,pair).fetchone()
        if n:
            self.reader.issue(reason,invalidate=False,exchange=pair[0],symbol=pair[1],channel='depth',
                              first_seq=first,last_seq=last,records=n)
            self.mapper.issues['sequence_gap'] += 1
            self.db.execute('DELETE FROM binance_gaps WHERE '+where,pair)
        self.waiting.discard(pair)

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
