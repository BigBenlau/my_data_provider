"""Binance 指定現貨一檔長時間靜默時，在原連線及共用 REST 預算內核對。"""
import asyncio
from decimal import Decimal, InvalidOperation
import json
import sqlite3
import time

from .transport import retry_after

FEED = 'binance/GRTUSDT/bookTicker'
STREAM = 'grtusdt@bookTicker'
LIST_AFTER, REST_AFTER = 180, 300
VERIFY_AGAIN, LIST_TIMEOUT = 10, 10
QUIET = {'observing','listed_quiet','verified_quiet'}
CHECKING = {'checking_subscription','checking_quote','quote_unavailable','awaiting_market','no_market_sample'}


def probe_feed(config):
    # 訂閱、排程、觀測、修復及交接共用此商品。明確設為空值可停用。
    symbol = config.get('redundancy',config).get('quiet_quote_symbol','GRTUSDT')
    if symbol is None:
        return None
    if not isinstance(symbol,str) or not symbol.isascii() or not symbol.isalnum() or symbol!=symbol.upper():
        raise ValueError('quiet_quote_symbol must be an uppercase spot symbol or null')
    return f'binance/{symbol}/bookTicker'


def quiet_reason(raw, now, written, limit):
    # 舊心跳沿用原判定。只使用本會話、本商品已落盤的那一筆報價。
    check = raw.get('quote_check')
    if not check or check.get('session') != raw.get('session'):
        return None
    if check.get('listing') in ('missing','timeout','rejected'):
        return 'subscription_' + check['listing']
    if not raw.get('last_delivery'):
        return 'awaiting_market' if now-(raw.get('session_started_us') or 0)/1e6<=REST_AFTER else 'no_market_sample'
    age = now-(raw.get('last_data_us') or 0)/1e6
    if age<=limit:
        return None
    if raw['last_delivery']>written:
        return 'awaiting_disk'
    if now-max(raw.get('last_control_us') or 0,raw.get('last_activity_us') or 0)/1e6>75:
        return 'control_stale'
    if check.get('rest')=='mismatch':
        return 'quote_mismatch'
    if age<LIST_AFTER:
        return 'observing'
    if not 0<=now-check.get('listed_at',0)<=LIST_AFTER+LIST_TIMEOUT+5:
        return 'checking_subscription'
    if age<REST_AFTER:
        return 'listed_quiet'
    if check.get('rest')=='match' and 0<=now-check['rest_at']<=REST_AFTER+15:
        return 'verified_quiet'
    return 'quote_unavailable' if check.get('rest')=='unavailable' else 'checking_quote'


def prices(data, keys):
    # 價量以十進制核對，拒絕缺欄或非有限值，也接受不同小數位數的同值。
    try:
        values = tuple(Decimal(str(data[k])) for k in keys)
    except (KeyError, IndexError, TypeError, InvalidOperation):
        return None
    return values if all(v.is_finite() and v>=0 for v in values) else None


class SpotBookProbe:
    def __init__(self, worker, raw, session, candidate=lambda: False):
        # 每條現役及候選線各有自己的請求 ID、原生行情和檢查結果。
        self.worker,self.raw,self.session = worker,raw,session
        self.symbol = probe_feed(getattr(worker,'config',{})).split('/')[1]
        self.stream = self.symbol.lower()+'@bookTicker'
        self.started = time.time()
        self.candidate = candidate
        self.check = raw['quote_check'] = dict(session=session)
        self.request_id = 1
        self.pending = None
        self.next_list = self.next_rest = self.mismatch = 0
        self.book = None

    def market(self, data):
        # 真正收到指定商品更新才重置靜默期限。比較時再核對這筆行情已持久化。
        self.book = [data.get(k) for k in ('b','B','a','A')]
        self.check.clear()
        self.check['session'] = self.session
        self.pending = None
        self.next_list = self.next_rest = self.mismatch = 0

    def reply(self, obj):
        # 遲到回覆或前一輪回覆不能影響新行情，訂閱 ACK 的 id=1 仍交原有路由。
        if type(obj.get('id')) is not int or not 2<=obj['id']<=self.request_id:
            return False
        if self.pending and obj['id']==self.request_id:
            result = obj.get('result')
            self.pending = None
            if isinstance(result,list) and self.stream in result:
                self.check.update(listing='present',listed_at=time.time())
            else:
                self.check['listing'] = 'missing' if isinstance(result,list) else 'rejected'
                self.next_list = time.time()+60
        return True

    async def listing(self, ws, now):
        # 在接收本商品的同一條線詢問訂閱清單，其他商品持續活躍亦按時查詢。
        if self.pending is not None:
            if now>=self.pending:
                self.pending = None
                self.check['listing'] = 'timeout'
                self.next_list = now+60
            return
        self.request_id += 1
        self.pending = now+LIST_TIMEOUT
        self.next_list = now+LIST_AFTER
        await ws.send_json(dict(method='LIST_SUBSCRIPTIONS',id=self.request_id))

    async def request(self, claim):
        # 只查這一個商品。無論由哪一席發出，權重、回應和 429 冷卻均共用。
        import aiohttp
        worker = self.worker
        book,headers,cooldown = None,{},0
        endpoint = worker.config['rest']['binance']+'/ticker/bookTicker'
        try:
            async with worker.rest_http.get(endpoint,params={'symbol':self.symbol},proxy=worker.proxy,
                    timeout=aiohttp.ClientTimeout(total=worker.config['rest_timeout'])) as response:
                headers = dict(response.headers)
                if response.status==200:
                    data = json.loads(await response.text())
                    keys = ('bidPrice','bidQty','askPrice','askQty')
                    if isinstance(data,dict) and data.get('symbol')==self.symbol and prices(data,keys):
                        book = [data[k] for k in keys]
                elif response.status in (418,429):
                    cooldown = retry_after(response.headers.get('Retry-After'))
        except (aiohttp.ClientError, OSError, TimeoutError, ValueError):
            pass
        owned = await worker.schedule.call('finish_quote',self.symbol,claim,book,cooldown,headers)
        return dict(at=claim['at'],book=book) if owned else None

    def compare(self, result, now):
        # 僅在兩次獨立 REST 觀察相隔至少十秒且同一筆 WS 仍未更新時確認偏差。
        if not result or not result['book'] or not self.book or prices(self.book,range(4)) is None:
            if self.check.get('rest')!='mismatch':
                self.check['rest'] = 'unavailable'
            self.next_rest = now+VERIFY_AGAIN
            return
        at = result['at']
        if at <= self.check.get('rest_at',0):
            self.next_rest = now+VERIFY_AGAIN
            return
        self.check['rest_at'] = at
        if prices(result['book'],range(4))==prices(self.book,range(4)):
            self.check['rest'] = 'match'
            self.mismatch = 0
            self.next_rest = at+REST_AFTER
        else:
            self.mismatch = self.mismatch or at
            self.check['rest'] = 'mismatch' if at-self.mismatch>=VERIFY_AGAIN else 'confirming'
            self.next_rest = now+(60 if self.check['rest']=='mismatch' else VERIFY_AGAIN)

    async def rest(self, now):
        # 當 HTTP 等候期間已有新行情或換了會話，這份回應僅進共用快取。
        delivery = self.raw.get('last_delivery',0)
        last = (self.raw.get('last_data_us') or self.raw.get('session_started_us') or self.started*1e6)/1e6
        since = max(last,now-REST_AFTER,
                    self.check.get('rest_at',0)+VERIFY_AGAIN if self.mismatch else 0)
        try:
            result = await self.worker.schedule.call('claim_quote',self.worker.owner,self.symbol,since)
            if result is None:
                # 另一席正在查詢或暫無配額時短暫等待，逾期才報診斷不可用。
                if delivery==self.raw.get('last_delivery',0):
                    waiting = self.check.setdefault('waiting_since',now)
                    if self.check.get('rest')!='mismatch':
                        self.check['rest'] = 'waiting' if now-waiting<30 else 'unavailable'
                    self.next_rest = now+VERIFY_AGAIN
                return
            if result and 'token' in result:
                result = await self.request(result)
        except sqlite3.Error:
            result = None
        if delivery==self.raw.get('last_delivery',0):
            self.check.pop('waiting_since',None)
            if not delivery or delivery>self.worker.spool.written:
                result = None
            self.compare(result,time.time())

    async def run(self, ws):
        # 專用計時不依賴整組的最後一筆訊息；休眠或等 REST 時不阻礙 WebSocket 接收。
        while True:
            now = time.time()
            last = (self.raw.get('last_data_us') or self.raw.get('session_started_us') or self.started*1e6)/1e6
            # 候選的驗證期限只有 120 秒；仍須同會話真行情，再提前查訂閱與價量。
            list_after,rest_after = (30,60) if self.candidate() else (LIST_AFTER,REST_AFTER)
            list_due = self.pending or max(last+list_after,self.next_list)
            rest_due = max(last+rest_after,self.next_rest)
            if now>=list_due:
                await self.listing(ws,now)
            if now>=rest_due:
                await self.rest(now)
            await asyncio.sleep(max(.1,min(self.pending or max(last+list_after,self.next_list),
                                           max(last+rest_after,self.next_rest))-time.time()))


def confirmed_quiet(raw, written, now, born=0):
    # 候選換線和容器退役均須實際落盤，且訂閱與 REST 的證據來自這筆行情之後。
    check = raw.get('quote_check',{})
    received = (raw.get('last_data_us') or 0)/1e6
    return (raw.get('connected') and raw.get('subscribed') and raw.get('session')==check.get('session')
            and 0<raw.get('last_delivery',0)<=written and 0<received<=now and received>=born
            and check.get('listing')=='present' and check.get('rest')=='match'
            and received<=check.get('listed_at',0)<=now and now-check['listed_at']<=LIST_AFTER+LIST_TIMEOUT
            and received<=check.get('rest_at',0)<=now and now-check['rest_at']<=REST_AFTER+15)
