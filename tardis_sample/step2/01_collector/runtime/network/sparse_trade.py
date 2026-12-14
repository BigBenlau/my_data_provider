"""僅供 GRT 成交靜默交接使用的公開查證，不把診斷回應送入行情 spool。"""
import asyncio
from datetime import datetime
import json
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from urllib.error import HTTPError
import uuid

from .transport import retry_after

SYMBOLS = {
    'binance':('GRTUSDT','trade'), 'binance-futures':('GRTUSDT','trade'),
    'bybit':('GRTUSDT','publicTrade'), 'bybit-spot':('GRTUSDT','publicTrade'),
    'okex':('GRT-USDT','trades-all'), 'okex-swap':('GRT-USDT-SWAP','trades-all'),
    'coinbase':('GRT-USD','matches'), 'upbit':('KRW-GRT','trade')
}


def route(market):
    # 各交易所只查指定市場的最近一筆公開成交。
    symbol,_ = SYMBOLS[market]
    if market=='upbit':
        return 'https://api.upbit.com/v1/trades/ticks',dict(market=symbol,count=1)
    if market.startswith('okex'):
        return 'https://www.okx.com/api/v5/market/trades',dict(instId=symbol,limit=1)
    if market.startswith('bybit'):
        return 'https://api.bybit.com/v5/market/recent-trade',dict(
            category='linear' if market=='bybit' else 'spot',symbol=symbol,limit=1)
    if market=='coinbase':
        return f'https://api.exchange.coinbase.com/products/{symbol}/trades',dict(limit=1)
    base = 'api.binance.com/api/v3' if market=='binance' else 'fapi.binance.com/fapi/v1'
    return f'https://{base}/trades',dict(symbol=symbol,limit=1)


def parse(market, data):
    # 回應路由或成交身分不完整即拒絕。時間統一轉為毫秒。
    symbol,_ = SYMBOLS[market]
    if market.startswith('bybit'):
        item = data['result']['list'][0]
        if (data['retCode']!=0 or item['symbol']!=symbol
                or data['result']['category']!=route(market)[1]['category']):
            raise ValueError('Bybit trade query failed')
        ident,stamp = item['execId'],item['time']
    elif market.startswith('okex'):
        item = data['data'][0]
        if data['code']!='0' or item['instId']!=symbol:
            raise ValueError('OKX trade query failed')
        ident,stamp = item['tradeId'],item['ts']
    elif market=='upbit':
        if data[0]['market']!=symbol:
            raise ValueError('Upbit trade query failed')
        ident,stamp = data[0]['sequential_id'],data[0]['timestamp']
    elif market=='coinbase':
        stamp = datetime.fromisoformat(data[0]['time'].replace('Z','+00:00'))
        if stamp.tzinfo is None:
            raise ValueError('missing trade timezone')
        ident,stamp = data[0]['trade_id'],int(stamp.timestamp()*1000)
    else:
        ident,stamp = data[0]['id'],data[0]['time']
    if type(ident) not in (int,str) or not str(ident).strip() or int(stamp)<=0:
        raise ValueError('invalid trade identity')
    return dict(id=str(ident),time_ms=int(stamp))


def latest(schedule, market):
    # 只在主機交接持鎖時執行。配額、429 冷卻與正式排程共用，網絡期間沒有 SQLite 交易。
    token = schedule.diagnostic(market)
    if not token:
        raise ValueError('diagnostic budget unavailable')
    endpoint,params = route(market)
    request = Request(endpoint+'?'+urlencode(params),headers={'User-Agent':'step2-collector','Cache-Control':'no-cache'})
    cooldown,headers = 0,{}
    try:
        with urlopen(request,timeout=4) as response:
            headers = dict(response.headers)
            data = json.loads(response.read(65536))
    except HTTPError as exc:
        if exc.code in (418,429):
            cooldown = max(5,retry_after(exc.headers.get('Retry-After')))
        raise
    finally:
        schedule.diagnostic_feedback(market,cooldown,headers,token)
    return parse(market,data)


async def list_subscriptions(ws,worker,group):
    # 同條 KRW 成交線用原有 DEFAULT 格式，限制查詢頻率，收到實際成交後停止探測。
    if worker.worker_id=='B':
        await asyncio.sleep(3)
    while not worker.stop.is_set():
        await asyncio.sleep(30)
        if group['stats']['upbit/KRW-GRT/trade'].get('last_delivery'):
            await worker.stop.wait()
            return
        if await worker.schedule.call('diagnostic','upbit',True):
            group['list_ticket'] = uuid.uuid4().hex
            await ws.send_json([{'ticket':group['list_ticket']},{'method':'LIST_SUBSCRIPTIONS'},{'format':'DEFAULT'}])


def listed(group, obj):
    # 只使用當期同 ticket 且明列此商品的訂閱回應。確認不增加行情筆數。
    if not group.get('list_ticket') or obj.get('ticket')!=group['list_ticket']:
        return
    group.pop('list_ticket',None)
    raw = group['stats']['upbit/KRW-GRT/trade']
    ok = any(s.get('type')=='trade' and 'KRW-GRT' in s.get('codes',[]) for s in obj.get('result',[]))
    now = time.time()
    raw.update(subscribed=bool(ok or raw.get('last_delivery')),listed_at=now if ok else 0,last_control_us=int(now*1e6))
