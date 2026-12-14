"""單一 USD-M 快照世代的分岔證明。平時只記錄每次修改前的稀疏價位。"""
from collections import deque
from common import dec
from .core import BookError


class Branches:
    def __init__(self, limit):
        # 環形歷史隨簿銷毀，絕不跨商品、連線或快照世代。
        self.history = deque(maxlen=limit)
        self.other = self.parent = None
        self.pending = []
        self.released = []
        self.steps = 0

    def state_at(self, book, target):
        # 從主鏈還原共同前序或後繼，連刪檔及次檔一併驗證。
        state = [book.bids.values.copy(),book.asks.values.copy()]
        at = book.last
        for prev,undo in reversed(self.history):
            if target == at:
                return state
            if target > at:
                return None
            for side,changes in zip(state,undo):
                tokens = iter(changes.split())
                for p,amount in zip(tokens,tokens):
                    if amount=='-':
                        side.pop(dec(p),None)
                    else:
                        side[dec(p)] = dec(amount)
            at = prev
        if at == target:
            return state
        if target > at:
            return None
        raise BookError('branch_history_exhausted')

    def alternative(self, book, data, prev, end):
        # 一條已建立的主鏈加一條候選，第三條歧義路徑保守失效。
        if self.other is None:
            self.state = self.state_at(book,prev)
            if self.state is None:
                raise BookError('sequence_gap')
            self.parent = prev
        elif self.other != prev:
            raise BookError('branch_ambiguous')
        for side,changes in zip(self.state,(data['b'],data['a'])):
            for price,amount in changes:
                price,amount = dec(price),dec(amount)
                if amount:
                    side[price] = amount
                else:
                    side.pop(price,None)
        self.other = end
        return self.resolve(book)

    def resolve(self, book):
        # 只釋放匯合前暫扣的主鏈行情，保留各自的交易所及接收時間。
        self.steps += 1
        if self.steps > self.history.maxlen:
            raise BookError('branch_buffer_overflow')
        if self.other > book.last:
            return None
        main = self.state_at(book,self.other)
        if main is None:
            return None
        if main != self.state:
            raise BookError('branch_conflict')
        self.other = self.parent = self.state = None
        self.steps = 0
        rows,self.pending = self.pending,[]
        if rows:
            self.released = rows[:-1]
            return rows[-1]

    def apply(self, book, data, end):
        # 保存回滾值，正常銜接不複製全簿。
        undo = ([],[])
        book.bids.apply(data['b'],undo[0])
        book.asks.apply(data['a'],undo[1])
        if end > book.last:
            # 以可逆十進位字串保存變更，降低兩萬筆歷史中常駐的 Decimal 物件數。
            packed = tuple(' '.join(f'{p} {q if q is not None else "-"}' for p,q in reversed(changes))
                           for changes in undo)
            self.history.append((book.last,packed))
        book.last = end
