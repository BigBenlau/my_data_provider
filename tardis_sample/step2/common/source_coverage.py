"""當次採集設定內的原生來源及其 Tardis 輸出，用於交接與缺口定位。"""
DAY_US = 86_400_000_000
MARGIN_US = 120_000_000
SOURCES = {
    'binance': {'trades': ('trade',), 'book_ticker': ('bookTicker',), 'quotes': ('depth','depthSnapshot'),
                'derivative_ticker': ('ticker','markPrice@1s','openInterest'), 'liquidations': ('forceOrder',)},
    'bybit': {'trades': ('publicTrade',), 'book_ticker': ('orderbook.1',), 'quotes': ('orderbook.50',),
              'derivative_ticker': ('tickers',), 'liquidations': ('allLiquidation',)},
    'okx': {'trades': ('trades-all','trades'), 'book_ticker': ('bbo-tbt',), 'quotes': ('books',),
            'derivative_ticker': ('tickers','mark-price','funding-rate','open-interest','index-tickers'),
            'liquidations': ('liquidation-orders',)},
    'coinbase': {'trades': ('matches',), 'book_ticker': ('ticker',), 'quotes': ('level2_batch',)},
    'upbit': {'trades': ('trade',), 'quotes': ('orderbook',)},
}


def output_sources(family, channel):
    # 完整 Binance 深度的頻率後綴不影響相依表，舊聚合與逐筆成交各保留來源名稱。
    native = 'depth' if channel.startswith('depth@') else channel
    return [target for target,names in SOURCES[family].items() if native in names]


def expected_sources(manifest, mapper):
    # 只使用本次 manifest 的已展開清單；無歷史設定時由報告明示範圍未知。
    result = {}
    for market, settings in manifest.get('config',{}).get('market_settings',{}).items():
        targets = {}
        for channel in settings['channels']:
            for target in output_sources(mapper.family,channel):
                if target in mapper.types[market]:
                    targets.setdefault(target,[]).append(channel)
        result[market] = dict(symbols=settings['symbols'], outputs=targets)
    return result


def capture_end(item):
    # 新版右界不含終點，舊式結束接收時間包含末微秒。運行中只用可證實的凍結前綴。
    for key in ('capture_end_us_exclusive','ended_us','verified_receive_through_us','requested_receive_through_us'):
        value = item.get(key)
        if value is not None:
            return value + int(key=='ended_us')
