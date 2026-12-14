"""訂單簿價位、無效資料與重置例外。"""
import heapq
from common import dec



class BookError(ValueError):
    """訂單簿無法可靠接合或已超出已知快照範圍。"""


class Side:
    def __init__(self, bid):
        # 買盤反向儲存價位，使兩側都能用最小堆積取得最佳價。
        # 字典保存每個價位的最新數量，堆積只負責快速定位最佳價。
        self.values = {}
        self.heap = []
        self.sign = -1 if bid else 1

    def apply(self, levels, undo=None):
        # 每檔數量都是絕對值，零數量刪除該價位。
        # 非零數量覆寫該價位；堆積中殘留的已刪價位會在取最佳價時清理。
        for price, amount in levels:
            price, amount = dec(price), dec(amount)
            if undo is not None:
                undo.append((price,self.values.get(price)))
            if amount == 0:
                self.values.pop(price, None)
            else:
                if price not in self.values:
                    heapq.heappush(self.heap, self.sign * price)
                self.values[price] = amount
        if len(self.heap) > 2 * len(self.values) + 1000:
            self.heap = [self.sign * price for price in self.values]
            heapq.heapify(self.heap)

    def best(self):
        # 延遲清除已從價位字典刪除的堆積項目。
        # 從堆頂找到仍在字典的價位，回傳其價格與最新絕對數量。
        while self.heap and self.sign * self.heap[0] not in self.values:
            heapq.heappop(self.heap)
        if not self.heap:
            raise BookError('empty_side')
        price = self.sign * self.heap[0]
        return price, self.values[price]


def invalid_payload(mapper, record, exc, item=None):
    # mapper 可單獨使用；正式重播另將每個損壞成員的實際錯誤送進來源日誌。
    # 把異常計入 mapper 的品質統計，若重播已掛上回報函式則記下來源位置。
    mapper.issues['invalid_payload'] += 1
    handler = getattr(mapper, 'on_invalid', None)
    if handler is not None:
        handler(record, exc, item)
