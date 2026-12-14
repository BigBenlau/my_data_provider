"""固定五家交易所八市場的原文和獨立期望值，直接驗證完整 CSV。"""
import csv
import json
from pathlib import Path
import tempfile
import unittest

from test_pipeline_boundaries import raw_fixture, old, norm, MID, compare

MS = MID//1000
BUY = dict(id='7',side='buy',price='100',amount='2')
BOOK = dict(ask_price='101',ask_amount='3',bid_price='99',bid_amount='4')
BIDS,ASKS = [['99','4']],[['101','3']]
FAMILIES = {'binance':['binance','binance-futures'],'bybit':['bybit','bybit-spot'],
            'okx':['okex','okex-swap'],'coinbase':['coinbase'],'upbit':['upbit']}
SYMBOLS = {'okex':'{}-USDT','okex-swap':'{}-USDT-SWAP','coinbase':'{}-USD','upbit':'KRW-{}'}
DERIVATIVES = ('binance-futures','bybit','okex-swap')


def binance(m, s):
    # 兩種深度首筆都可接合序號十，請求與回應使用真實控制欄位。
    depth = 'depth@100ms' if m=='binance' else 'depth@0ms'
    yield depth,None
    yield 'depthSnapshot',dict(lastUpdateId=10,bids=BIDS,asks=ASKS,T=MS)
    data = {depth:dict(U=11,u=11,pu=10,b=BIDS,a=ASKS),
            'trade':dict(t=7,p='100',q='2',T=MS,m=False),'bookTicker':dict(u=2,b='99',B='4',a='101',A='3')}
    if m=='binance-futures':
        data.update(ticker=dict(c='100'),forceOrder=dict(o=dict(s=s,X='FILLED',S='SELL',p='100',z='2',T=MS)))
        data['markPrice@1s'] = dict(i='102',p='103',r='0',T=MS+10)
    for channel, fields in data.items():
        yield channel,dict(stream=f'{s.lower()}@{channel}',data=dict(fields,s=s,E=MS))
    if m=='binance-futures':
        yield 'openInterest',dict(symbol=s,openInterest='6',time=MS)


def bybit(m,s):
    # 原生清算方向為持倉方向。
    book = dict(s=s,u=10,b=BIDS,a=ASKS)
    trade = dict(s=s,i='7',S='Buy',p='100',v='2',T=MS)
    items = {'publicTrade':[trade],'orderbook.1':book,'orderbook.50':book}
    if m=='bybit':
        items.update(allLiquidation=[trade],tickers=dict(symbol=s,lastPrice='100',indexPrice='102',
                     markPrice='103',openInterest='6',fundingRate='0',nextFundingTime=MS+10))
    for channel,item in items.items():
        yield channel,dict(topic=channel+'.'+s,type='snapshot',ts=MS,data=item)


def okx(m,s):
    # 指數先抵達，後續各欄的更新以張數及資金時間固定斷言。
    book = dict(bids=BIDS,asks=ASKS,seqId=4,prevSeqId=-1)
    items = {'trades-all':dict(side='buy',tradeId='7',px='100',sz='2'),'books':book,'bbo-tbt':book}
    if m=='okex-swap':
        items.update({'index-tickers':dict(idxPx='102'),'tickers':dict(last='100'),'mark-price':dict(markPx='103'),
                      'funding-rate':dict(fundingTime=MS+10,fundingRate='0'),'open-interest':dict(oi='6'),
                      'liquidation-orders':dict(details=[dict(side='sell',sz='2',bkPx='100',ts=MS)])})
    for channel,item in items.items():
        ident = s.removesuffix('-SWAP') if channel=='index-tickers' else s
        arg = dict(channel=channel,instId=ident) if channel!='liquidation-orders' else dict(channel=channel,instType='SWAP')
        yield channel,dict(arg=arg,action='snapshot',data=[dict(item,ts=MS,instId=ident)])


def coinbase(m,s):
    # match 方向是掛單方。
    base = dict(product_id=s,time='2024-01-01T00:00:00Z')
    yield 'matches',dict(base,type='match',trade_id=7,price='100',size='2',side='sell')
    yield 'level2_batch',dict(base,type='snapshot',bids=BIDS,asks=ASKS)
    yield 'ticker',dict(base,type='ticker',best_ask='101',best_ask_size='3',best_bid='99',best_bid_size='4')


def upbit(m,s):
    # 上幣交易所提供完整訂單簿。
    yield 'trade',dict(code=s,type='trade',sequential_id=7,ask_bid='BID',trade_price=100,trade_volume=2,trade_timestamp=MS)
    unit = dict(ask_price=101,ask_size=3,bid_price=99,bid_size=4)
    yield 'orderbook',dict(code=s,type='orderbook',orderbook_units=[unit],timestamp=MS)


def fixture(family):
    # 商品、場地與輸出契約獨立列出，避免從被測 mapper 反推結果。
    for market in FAMILIES[family]:
        for token in ('BTC','ETH','SOL','GRT'):
            symbol = SYMBOLS.get(market,'{}USDT').format(token)
            factory = {'binance':binance,'okx':okx,'bybit':bybit,'coinbase':coinbase,'upbit':upbit}[family]
            for channel,data in factory(market,symbol):
                kind = 'rest' if channel in ('depthSnapshot','openInterest') else 'ws'
                base = dict(exchange=market,symbol=symbol,channel=channel,session='s',generation=1,local_timestamp=MID+99)
                if data is None:
                    yield dict(base,kind='event',event='snapshot_begin')
                else:
                    yield dict(base,kind=kind,raw=json.dumps(data),time_unit='ms')


def expected(m):
    # 逐列核對所有觸發和空值，避免只比最後一列。
    yield 'trades',[BUY]
    yield 'quotes',[BOOK]
    if m!='upbit':
        yield 'book_ticker',[BOOK]
    if m in DERIVATIVES:
        yield 'liquidations',[dict(BUY,id='',side='sell')]
        last = dict(last_price='100')
        indexed = dict(last,index_price='102')
        marked = dict(indexed,mark_price='103')
        funding = dict(marked,funding_timestamp=str(MID+10000),funding_rate='0')
        final = dict(funding,open_interest='6')
        yield 'derivative_ticker',{'bybit':[final],'binance-futures':[last,funding,final],
                                   'okex-swap':[indexed,marked,funding,final]}[m]


def headers(target):
    # 即使兩階段都改錯同一份 schema，仍由固定欄位順序偵測。
    fields = ['exchange','symbol','timestamp','local_timestamp']
    if target in ('book_ticker','quotes'):
        return fields+['ask_amount','ask_price','bid_price','bid_amount']
    if target=='derivative_ticker':
        return fields+['funding_timestamp','funding_rate','predicted_funding_rate','open_interest',
                       'last_price','index_price','mark_price']
    return fields+['id','side','price','amount']


class FullMarketMatrix(unittest.TestCase):
    def test_fixed_native_records(self):
        # 走正式離線入口，逐個檔案與獨立事件比對。
        with tempfile.TemporaryDirectory() as temp:
            count = sources = 0
            for family,markets in FAMILIES.items():
                cfg = old.group_config(family)
                records = list(fixture(family))
                keys = {(r['exchange'],r['symbol'],r['channel']) for r in records}
                self.assertEqual(keys,{(m,s,c) for m,v in cfg['market_settings'].items()
                                       for s in v['symbols'] for c in v['channels']})
                sources += len(keys)
                root = Path(temp)/family
                raw_fixture(root,records,cfg)
                out = root.parent/(family+'-csv')
                result = norm.replay(norm.mapper_for(family),root,out)
                self.assertFalse(result['mapper_issues'])
                files = set(out.rglob('*.csv'))
                ref = root.parent/(family+'-ref')
                for market in markets:
                    for symbol in cfg['market_settings'][market]['symbols']:
                        for target,rows in expected(market):
                            path = out/market/target/f'2024-01-01_{symbol}.csv'
                            with path.open() as handle:
                                reader = csv.DictReader(handle)
                                self.assertEqual(reader.fieldnames,headers(target))
                                base = dict.fromkeys(headers(target),'')
                                base.update(exchange=market,symbol=symbol,timestamp=str(MID),local_timestamp=str(MID+99))
                                desired = [dict(base,**row) for row in rows]
                                self.assertEqual(list(reader),desired,str(path))
                            destination = ref/path.relative_to(out)
                            destination.parent.mkdir(parents=True,exist_ok=True)
                            with destination.open('w',newline='') as f:
                                writer = csv.DictWriter(f,headers(target))
                                writer.writeheader()
                                writer.writerows(desired)
                            files.remove(path)
                            count += 1
                self.assertFalse(files)
                r = compare.compare(out,ref,root.parent/(family+'-result'),MID,MID+1000)
                self.assertEqual(len(r['results']),len(result['csv_receipts']))
                for row in r['results']:
                    self.assertEqual(row['assessment'],'compared')
                    matched = row.get('ids_with_matching_content',row.get('exact_event_rows_matched'))
                    self.assertEqual((row['ours']['rows'],row['tardis']['rows']),(matched,matched))
            self.assertEqual((sources,count),(148,116))
