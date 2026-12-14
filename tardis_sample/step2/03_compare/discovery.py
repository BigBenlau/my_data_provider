"""解析時間與兩側標準路徑，驗證交易所和日期。"""
from datetime import datetime
from pathlib import Path

from common import SCHEMAS
from common.source_coverage import DAY_US
from .event_window import normalization



def timestamp(value):
    # 接受 epoch 微秒或含時區的 ISO 時間；拒絕模糊的無時區時間。
    if value.isdigit():return int(value)
    dt=datetime.fromisoformat(value.replace('Z','+00:00'))
    if dt.tzinfo is None:raise ValueError('ISO timestamp must include timezone')
    return int(dt.timestamp()*1e6)


def files(root):
    # 尋找標準目錄內的 CSV/gzip，依市場、類型、日期、商品建立索引並拒絕重複來源。
    result={}
    for p in Path(root).glob('*/*/*_*.csv*'):
        if not (p.name.endswith('.csv') or p.name.endswith('.csv.gz')):continue
        market,target=p.parent.parent.name,p.parent.name
        if target not in SCHEMAS:continue
        stem=p.name.removesuffix('.gz').removesuffix('.csv');day,symbol=stem.split('_',1)
        k=(market,target,day,symbol)
        if k in result:raise ValueError(f'duplicate CSV/gzip source for {k}')
        result[k]=p
    return result


def daily_candidates(root,day,exchange):
    # 同時支援指定批次、全部批次父目錄與原有 merged 家族目錄。
    root = Path(root)
    yield root/'daily'/day/exchange
    yield root/'merged'/exchange/day
    yield root/exchange/day
    yield root/day/exchange
    yield from root.glob(f'*/daily/{day}/{exchange}')
    for folder in sorted(root.glob(f'sample-{day}-*')):
        yield folder/exchange


def daily_ours(day,exchange,root):
    # 僅依已完成報告核對交易所與時窗，拒絕隱性挑選樣本。
    low = timestamp(day+'T00:00:00Z')
    matches = set()
    for path in daily_candidates(root,day,exchange):
        if not (path/'normalization_report.json').is_file():
            continue
        meta = normalization(path,True)
        if meta.get('family')!=exchange or meta.get('utc_date') not in (None,day):
            raise ValueError(f'normalization family or date mismatch: {path}')
        start,end = meta.get('start_us'),meta.get('end_us')
        if (end is not None and end<=low) or (start is not None and start>=low+DAY_US):
            raise ValueError(f'normalization window mismatch: {path}')
        matches.add(path.resolve())
    if len(matches)!=1:
        raise ValueError(f'{day} {exchange} 在 {root} 找到 {len(matches)} 份報告，請用 --ours 指定 {sorted(map(str,matches))}')
    return matches.pop()
