"""固定資料、單程序、三次獨立子程序，量測重播與冷熱對帳，不啟動採集。"""
import argparse
import hashlib
from importlib import import_module
import json
import os
from pathlib import Path
import resource
from statistics import median
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
SAMPLE = 'binance-3min-1YzRNr/binance'
DAY = 86400000000
START = 1704067200000000
SCENARIOS = ('depth','revisions','binance','cold','warm')


def feed_record(channel, index, total):
    # 固定交錯的深度順序，成交事件分布於三日並集中在第四日收到。
    symbol = 'BTCUSDT'
    data = dict(s=symbol)
    if channel=='publicTrade':
        stamp = (START+index*3*DAY//total)//1000
        obj = dict(data=[dict(data,i=str(index),p='100',v='2',T=stamp,S='Buy')])
    else:
        n = index if index<2 else index ^ 1
        stamp = START//1000+n
        book = dict(data,u=n+1,b=[['99',str(n+1)]],a=[['101','4']])
        obj = dict(data=book,type='delta' if index else 'snapshot')
    obj.update(topic=channel+'.'+symbol,ts=stamp)
    return dict(exchange='bybit',symbol=symbol,channel=channel,raw=json.dumps(obj),seq=index+1,
                local_timestamp=START+3*DAY+index+180000000,kind='ws',session='long')


def prepare(root, n):
    # 每次基準使用全新根目錄，原始資料在計時前建立。
    for case,channel in [('depth','orderbook.50'),('revisions','publicTrade')]:
        source = root/case
        (source/'raw').mkdir(parents=True)
        cfg = dict(markets=['bybit'],market_settings={'bybit':dict(symbols=['BTCUSDT'],channels=[channel])})
        m = dict(schema_version=3,status='stopped',started_us=START,ended_us=START+5*DAY,config=cfg,
                 raw_records=n,health_at_stop=dict(data_quality='healthy'))
        (source/'manifest.json').write_text(json.dumps(m))
        with (source/'raw/1.jsonl').open('w') as handle:
            for i in range(n):
                handle.write(json.dumps(feed_record(channel,i,n))+'\n')


def checksum(root):
    # 比對所有一般及修訂 CSV 的相對路徑與完整內容。
    h = hashlib.sha256()
    for path in sorted(root.rglob('*.csv')):
        h.update(str(path.relative_to(root)).encode())
        h.update(path.read_bytes())
    return h.hexdigest()


def measured_stream(original, delays):
    # 每一千筆串流消費取一次經過時間，含讀取、呼叫端處理與提交，單位毫秒。
    def samples(*args, **kwargs):
        # 統計完整批量，排除不滿一千筆的尾批。
        at = time.perf_counter()
        for i,item in enumerate(original(*args,**kwargs),1):
            yield item
            if i%1000==0:
                now = time.perf_counter()
                delays.append((now-at)*1000)
                at = now
    return samples


def normalize(source, case, output, delays):
    # 不縮短快照暖機範圍，用相同的正式入口讀完原文。
    norm = import_module('02_normalize_tardis.normalization')
    reader = import_module('02_normalize_tardis.replay_input').RunReader
    reader.records = measured_stream(reader.records,delays)
    family = 'binance' if case=='binance' else 'bybit'
    path = ROOT/'01_collector/output/raw'/SAMPLE if case=='binance' else source/case
    options = dict(day='2024-01-04') if case=='revisions' else {}
    result = norm.replay(norm.mapper_for(family),path,output,**options)
    if result['status']!='complete' or case=='revisions' and len(result.get('revisions',{}))!=3:
        raise ValueError('unexpected replay status')
    return result['raw_records'],None


def compare(source, case, output, delays):
    # 冷熱快取只在同一次重複內共用，使用相同的 50,000 鍵限制。
    native = import_module('03_compare.03_compare_tardis')
    ticker = import_module('03_compare.book_ticker')
    csv_input = import_module('03_compare.csv_input')
    csv_input.read_rows = ticker.read_rows = measured_stream(csv_input.read_rows,delays)
    csv = ROOT/'02_normalize_tardis/output'/SAMPLE
    low = native.timestamp('2026-12-04T00:00:00Z')
    r = native.compare(csv,csv,output,low,low+DAY,reference_index=output.parent/'cache.sqlite',
                       jobs=1,book_ticker_max_keys=50000)
    if r['invalid_pairs'] or len(r['results'])!=32:
        raise ValueError('unexpected comparison status')
    n = sum(row['ours']['rows'] for row in r['results'])
    return n,hashlib.sha256(json.dumps(r['coverage_by_market_type'],sort_keys=True).encode()).hexdigest()


def child(args):
    # 耗時不含額外的業務摘要核對，RSS 為本次獨立程序峰值。
    sys.path.insert(0,str(args.code.resolve()))
    work = compare if args.case in ('cold','warm') else normalize
    delays = []
    at,cpu = time.perf_counter(),time.process_time()
    count,summary = work(args.output.parent.parent,args.case,args.output,delays)
    seconds,cost = time.perf_counter()-at,time.process_time()-cpu
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    print(json.dumps(dict(seconds=seconds,cpu_s=cost,records=count,records_s=count/seconds,
                          p99_ms_per_1000=sorted(delays)[int(len(delays)*.99)],
                          rss_bytes=rss*(1 if sys.platform=='darwin' else 1024),
                          business_sha256=summary or checksum(args.output))))


def visible_size(root):
    # 只計可見的工作檔與輸出，SQLite 已解除目錄連結的暫存頁無法由此觀測。
    size = 0
    for path in root.rglob('*'):
        try:
            if path.is_file():
                size += path.stat().st_size
        except FileNotFoundError:
            continue
    return size


def run_one(args, root, case):
    # 每個情境使用新的子程序，另由父程序每 50 毫秒採樣工作磁碟。
    command = [sys.executable,'-B',__file__,'--case',case,'--output',root/case,'--code',args.code]
    initial = peak = visible_size(root)
    with (root/(case+'.log')).open('w') as log:
        with subprocess.Popen(command,stdout=subprocess.PIPE,stderr=log,env=dict(os.environ,TMPDIR=str(root))) as proc:
            while proc.poll() is None:
                peak = max(peak,visible_size(root))
                time.sleep(.05)
            if proc.returncode:
                raise RuntimeError(str(log.name))
            row = json.loads(proc.stdout.read())
    row['work_bytes_peak'] = max(peak,visible_size(root))-initial
    return row


def main():
    # 常態以三次中位數判讀，原始數字亦保留。
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--code',type=Path,default=ROOT)
    parser.add_argument('--case',choices=SCENARIOS,help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.case:
        return child(args)
    args.output.mkdir(parents=True)
    prepare(args.output,24000)
    rows = {name:[] for name in SCENARIOS}
    for i in range(3):
        root = args.output/str(i)
        root.mkdir()
        for case in SCENARIOS:
            result = run_one(args,root,case)
            if rows[case] and rows[case][0]['business_sha256']!=result['business_sha256']:
                raise RuntimeError(f'nonrepeatable {case}')
            rows[case].append(result)
            (root/(case+'.json')).write_text(json.dumps(result))
    medians = {k:{f:median(r[f] for r in v) for f in v[0] if f!='business_sha256'} for k,v in rows.items()}
    (args.output/'performance.json').write_text(json.dumps(dict(medians=medians,runs=rows),indent=2)+'\n')


if __name__=='__main__':
    main()
