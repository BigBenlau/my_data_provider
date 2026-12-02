"""供採集與離線重播共用的 okx 原生協議。"""


def classify(feed, obj):
    # 依本交易所協議辨識 ACK、控制、錯誤與對應商品資料；不修改原文。
    if obj == 'pong': return 'control', None
    if not isinstance(obj, dict): return 'unexpected', None
    if obj.get('event') == 'error': return 'error', None
    arg = obj.get('arg', {})
    channel, symbol = feed['channel'], feed['symbol']
    if arg.get('channel') != channel:
        return 'control', None
    if channel == 'liquidation-orders' and arg.get('instType') == 'SWAP':
        if obj.get('event') == 'subscribe':
            return 'ack', None
        if any(item.get('instId') == symbol for item in obj.get('data', [])):
            return 'data', obj
        return 'control', None
    if arg.get('instId') == (symbol.removesuffix('-SWAP') if channel == 'index-tickers' else symbol):
        if obj.get('event') == 'subscribe': return 'ack', None
        if 'data' in obj: return 'data', obj
    return 'control', None
