"""逐日輸出、檔案控制代碼及批次統計。"""
from collections import OrderedDict
import csv
from common import SCHEMAS, encode



class Output:
    def __init__(self, root, types, journal, *, incoming=False):
        # 限制同時開啟的檔案數，每家只建立其市場支援的表格。
        # writer 追蹤輸出檔、待提交的逐檔統計和允許的輸出表種類。
        self.root = root
        self.types = types
        self.open = OrderedDict()
        self.groups = OrderedDict()
        self.pending = {}
        self.total = 0
        self.journal = journal
        self.incoming = incoming
        self.days = {d for d,_ in journal.targets.values()}

    def ensure(self, market, symbol, day):
        # 先建立當日表頭，讓有採集來源但未發生清算的日期仍有清算檔案。
        # 同一市場與商品在同一天只初始化一次，之後資料追加到既有表頭下方。
        if self.days and day not in self.days:
            return
        key = market, symbol, day
        if key in self.groups:
            self.groups.move_to_end(key)
            return
        for target in self.types[market]:
            rel = f'{market}/{target}/{day}_{symbol}.csv'
            path = self.root / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            try:
                handle = path.open('x', newline='', encoding='utf-8')
            except FileExistsError:
                continue
            with handle:
                csv.writer(handle).writerow(SCHEMAS[target])
        self.groups[key] = None
        if len(self.groups) > 128:
            self.groups.popitem(last=False)

    def write(self, target, row, day):
        # 依事件時間分檔，保留十進位精度，並分別記下最早及最晚時間。
        # CSV 的日期由 timestamp 決定，local_timestamp 仍保存原始接收微秒。
        if self.days and day not in self.days:
            return
        market, symbol = row['exchange'], row['symbol']
        timestamp = row['timestamp']
        self.ensure(market, symbol, day)
        rel = f'{market}/{target}/{day}_{symbol}.csv'
        if rel not in self.open:
            if len(self.open) >= 40:
                self.open.popitem(last=False)[1][0].close()
            handle = (self.root / rel).open('a', newline='', encoding='utf-8')
            self.open[rel] = handle, csv.writer(handle)
        self.open.move_to_end(rel)
        self.open[rel][1].writerow([encode(row.get(k)) for k in SCHEMAS[target]])
        count, low, high = self.pending.get(rel, (0, timestamp, timestamp))
        self.pending[rel] = count + 1, min(low, timestamp), max(high, timestamp)
        self.total += 1
        if len(self.pending) >= 128:
            self.flush_counts()

    def flush_counts(self):
        # 將已用完的逐檔統計寫到磁碟；活躍簿及成交去重由 mapper 獨立保留。
        # 提交當前逐檔統計後清空待寫集合，跨日遲到列仍可併回同一路徑。
        self.journal.save_counts(self.pending, incoming=self.incoming)
        self.pending.clear()

    def close(self):
        # 將所有剩餘輸出緩衝寫入磁碟。
        # 即使某檔關閉失敗也嘗試收尾其餘檔案，讓呼叫端能回報輸出錯誤。
        error = None
        while self.open:
            handle, _ = self.open.popitem()[1]
            try:
                handle.close()
            except OSError as exc:
                error = exc
        self.flush_counts()
        if error:
            raise error
