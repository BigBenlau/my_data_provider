"""按事件次數及盤口狀態比對 book_ticker。"""
from functools import lru_cache
from time import perf_counter

from common import LOG, SCHEMAS, dec, encode
from .csv_input import load_files, read_rows


@lru_cache(maxsize=32_768)
def normalized_number(value):
    # 同一價量字串可跨列重用，空值及十進位表示沿用共用規則。
    return '' if value == '' else encode(dec(value))


class BookTickerCounts:
    def __init__(self, db, max_keys):
        # 每組商品各自累計兩側的事件次數，額度按兩側合計的相異鍵計算。
        self.db = db
        self.max_keys = max_keys
        self.buffers = {'ours': {}, 'tardis': {}}
        self.spilled = False

    def read_member(self, path, side, intervals, receipt=None):
        # 直接讀固定的八個欄位，只為有效事件建鍵。
        events = self.buffers[side]
        other = 'tardis' if side == 'ours' else 'ours'
        capacity = self.max_keys - len(self.buffers[other])
        single = len(intervals) == 1
        start, end = intervals[0] if single else (0, 0)
        count = 0
        low = high = None
        for row in read_rows(path, SCHEMAS['book_ticker'],receipt=receipt):
            timestamp = int(row[2])
            if single:
                if not start <= timestamp < end:
                    continue
            elif not any(a <= timestamp < b for a, b in intervals):
                continue
            int(row[3])  # 檢查接收時間，事件匹配只使用事件時間。
            # 價量都是有限十進位字串或空字串，分隔符不會出現在任何一欄。
            state = '|'.join((normalized_number(row[4]), normalized_number(row[5]),
                              normalized_number(row[6]), normalized_number(row[7])))
            # 正負零沿用既有十進位鍵的表示。
            key = (state, timestamp if timestamp else normalized_number(row[2]))
            events[key] = events.get(key, 0) + 1
            count += 1
            if low is None or timestamp < low:
                low = timestamp
            if high is None or timestamp > high:
                high = timestamp
            if len(events) >= capacity:
                self.flush()
                capacity = self.max_keys
        return count, low, high

    def flush(self):
        # 跨過額度才建立磁碟表；同一鍵跨檔或跨批仍累加在同一列。
        if not self.spilled:
            self.db.execute('DROP TABLE IF EXISTS book_events')
            self.db.execute('CREATE TABLE book_events(state TEXT, stamp TEXT, '
                            'ours INTEGER DEFAULT 0, tardis INTEGER DEFAULT 0, '
                            'PRIMARY KEY(state,stamp)) WITHOUT ROWID')
            self.spilled = True
        for side, events in self.buffers.items():
            if events:
                sql = (f'INSERT INTO book_events(state,stamp,{side}) VALUES(?,?,?) '
                       f'ON CONFLICT(state,stamp) DO UPDATE SET {side}={side}+excluded.{side}')
                self.db.executemany(sql, ((state, str(stamp), n) for (state, stamp), n in events.items()))
                events.clear()
        self.db.commit()

    def totals(self):
        # 逐事件取兩側較小次數；盤口集合另按狀態去重，與事件時間無關。
        if self.spilled:
            self.flush()
            events = self.db.execute('SELECT sum(min(ours,tardis)), sum(ours>0), sum(tardis>0) FROM book_events').fetchone()
            states = self.db.execute('SELECT sum(a>0), sum(b>0), sum(a>0 AND b>0) FROM '
                                     '(SELECT max(ours) AS a, max(tardis) AS b FROM book_events GROUP BY state)').fetchone()
            return (*events, *states)
        ours, tardis = self.buffers['ours'], self.buffers['tardis']
        small, large = sorted((ours, tardis), key=len)
        matches = sum(min(n, large.get(key, 0)) for key, n in small.items())
        ours_states = {state for state, _ in ours}
        tardis_states = {state for state, _ in tardis}
        small, large = sorted((ours_states, tardis_states), key=len)
        return matches, len(ours), len(tardis), len(ours_states), len(tardis_states), sum(map(large.__contains__, small))


def count_book_ticker(db, row, ours, references, intervals, signatures, max_keys, receipt=None):
    # 每側只讀一次選中的檔案，所有檔案共用該商品的計數。
    started = perf_counter()
    counts = BookTickerCounts(db, max_keys)
    row['ours'] = load_files(ours, 'ours', None, lambda path: counts.read_member(path, 'ours', intervals, receipt))
    row['tardis'] = load_files(references, 'tardis', signatures, lambda path: counts.read_member(path, 'tardis', intervals))
    loaded = perf_counter()
    matches, unique_ours, unique_tardis, states_ours, states_tardis, shared = counts.totals()
    row['ours']['duplicate_identical_rows'] = row['ours']['rows'] - unique_ours
    row['tardis']['duplicate_identical_rows'] = row['tardis']['rows'] - unique_tardis
    row.update(ours_unique_bbo_states=states_ours, tardis_unique_bbo_states=states_tardis, shared_bbo_states=shared)
    LOG.info('event=book_ticker_timing market=%s symbol=%s date=%s load_seconds=%.4f summary_seconds=%.4f spilled=%s',
             row['exchange'], row['symbol'], row['date'], loaded-started, perf_counter()-loaded, counts.spilled)
    return matches
