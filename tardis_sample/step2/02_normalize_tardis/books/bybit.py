"""單遍讀取 Bybit 原文，用磁碟容納同一來源在不同席位觀測到的時間倒序。"""
from .pending import PendingBooks, book_message


class BybitBooks(PendingBooks):
    def __init__(self, mapper, reader, emit):
        # 原 seq 保留在暫存列；只有失序的來源需要依原生時間及更新 ID 重排。
        super().__init__(mapper,reader)
        self.emit = emit
        self.feeds = {}
        self.serial = 0
        self.db.execute('CREATE TEMP TABLE IF NOT EXISTS bybit_depth('
                        'feed,seq INTEGER,stamp,number,name,line,kind,local,encoding,raw,PRIMARY KEY(feed,seq)) WITHOUT ROWID')

    def consume(self, record):
        # 每個商品、頻道與有效 session 各自重建。其他來源繼續依提交序直接輸出。
        feed = record['exchange'],record['symbol'],record['channel']
        if feed[2] not in ('orderbook.50','orderbook.1'):
            yield from self.mapper.consume(record)
            return
        try:
            event = book_message(record)
        except (ValueError,TypeError,KeyError,IndexError,AttributeError):
            event = None
        state = self.feeds.get(feed)
        session = record.get('session')
        reset = record.get('event') in ('session_end','book_gap','disconnected')
        if state and (state['session']!=session or reset):
            self.invalidate(*feed)
            state = None
        if event is None:
            # 非法行情在其原始位置形成驗證邊界，控制心跳可略過。
            if record['kind'] in ('ws','data','message') and state:
                self.flush(feed)
            yield from self.mapper.consume(record)
            return
        _,_,stamp,number,_ = event
        order = stamp,number
        if state is None:
            self.serial += 1
            state = self.feeds[feed] = dict(id=self.serial,session=session,last=order,disordered=False)
        state['disordered'] |= order<state['last']
        state['last'] = order
        name,line,seq = self.reader.at
        # 原文直接入欄，不為每筆重新編碼完整 JSON 封裝，原始位置和時鐘獨立保存。
        self.db.execute('INSERT INTO bybit_depth VALUES(?,?,?,?,?,?,?,?,?,?)',
                        (state['id'],seq,stamp,number,name,line,record['kind'],record['local_timestamp'],
                         record.get('encoding'),record['raw']))

    def flush(self, feed):
        # SQLite 的排序可溢寫磁碟。資料及診斷保留各自原來的 seq、行號及接收時間。
        state = self.feeds.pop(feed,None)
        if state is None:
            return
        order = 'stamp,number,seq' if state['disordered'] else 'seq'
        if state['disordered']:
            self.mapper.issues['native_depth_reordered'] += 1
        base = dict(exchange=feed[0],symbol=feed[1],channel=feed[2],session=state['session'])
        args = (state['id'],)
        previous = self.reader.at
        try:
            rows = self.db.execute('SELECT name,line,seq,kind,local,encoding,raw FROM bybit_depth '
                                   'WHERE feed=? ORDER BY '+order,args)
            for name,line,seq,kind,local,encoding,raw in rows:
                self.reader.at = name,line,seq
                record = dict(base,kind=kind,seq=seq,local_timestamp=local,encoding=encoding,raw=raw)
                self.emit(self.consume_one(record))
        finally:
            self.reader.at = previous
        self.db.execute('DELETE FROM bybit_depth WHERE feed=?',args)

    def invalidate(self, market, symbol, channel):
        # 已完整收到的前綴先輸出，再丟棄跨不過缺口的舊簿。
        for feed in list(self.feeds):
            if feed[0]==market and feed[2]==channel and (not symbol or feed[1]==symbol):
                self.flush(feed)
        super().invalidate(market,symbol,channel)

    def reset(self):
        # 未知缺口或 run 結束時收尾各訂單簿，任何增量都不能越過此邊界。
        for feed in list(self.feeds):
            self.flush(feed)
        super().reset()
