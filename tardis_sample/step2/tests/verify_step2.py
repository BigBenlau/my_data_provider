"""Step2 離線批次驗收。所有輸出放在新的證據目錄，拒絕改寫樣本。"""
import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import subprocess
import sys
import time
import traceback

ROOT = Path(__file__).resolve().parents[1]
RAW = Path('01_collector/output/raw/binance-3min-1YzRNr/binance')
CSV = Path('02_normalize_tardis/output/binance-3min-1YzRNr/binance')
BASE = ROOT/'review/baseline.json'
SUITES = [('tests',230),('02_normalize_tardis/tests',26),('raw_history/tests',37)]


def read(path):
    # 解析獨立程序寫出的 JSON。
    return json.loads(path.read_bytes())


def sha(path):
    # 串流計算摘要，避免將大型原文全部放入記憶體。
    h = hashlib.sha256()
    with path.open('rb') as handle:
        for chunk in iter(lambda:handle.read(1024**2),b''):
            h.update(chunk)
    return h.hexdigest()


def check(condition, reason):
    # 即使使用最佳化直譯器執行也需保留所有斷言。
    if not condition:
        raise ValueError(reason)


def guard(base):
    # 每次全程前後皆驗證歸檔、收據、原報告與 CSV。
    for name,expected in {**base['settings'],**base['raw'],**base['csv']}.items():
        check(sha(ROOT/name)==expected,'sample changed: '+name)


def program_versions():
    # 每階段各存可重現的相對路徑清單指紋，避免兩輪驗收之間混入其他程式。
    versions = {}
    for stage in ('01_collector','02_normalize_tardis','03_compare','raw_history','common'):
        files = {str(f.relative_to(ROOT)):sha(f) for f in (ROOT/stage).rglob('*.py')
                 if not {'output','tests'}.intersection(f.relative_to(ROOT).parts)}
        versions[stage] = hashlib.sha256(json.dumps(files,sort_keys=True).encode()).hexdigest()
    return versions


def execute(out, result, name, *args):
    # 保存完整錯誤輸出、回傳值、時間和子程序資源使用量。
    cmd = [sys.executable,'-B',*map(str,args)]
    begin = time.monotonic()
    with (out/(name+'.json')).open('wb') as stdout,(out/(name+'.log')).open('wb') as stderr:
        process = subprocess.Popen(cmd,cwd=ROOT,stdout=stdout,stderr=stderr,env=dict(os.environ,TMPDIR=str(out)))
        _,status,usage = os.wait4(process.pid,0)
        process.returncode = os.waitstatus_to_exitcode(status)
    result['runs'][name] = dict(command=cmd,code=process.returncode,seconds=round(time.monotonic()-begin,4),
                                cpu_s=usage.ru_utime+usage.ru_stime,rss_bytes=usage.ru_maxrss*(1 if sys.platform=='darwin' else 1024))
    check(process.returncode==0,name+' failed, see '+name+'.log')


def suites(out,result):
    # 跨階段回歸已在主測試集中執行，另外保留八組觀察值以供版本間檢視。
    execute(out,result,'plan','01_collector/01_collect.py','plan')
    plan = read(out/'plan.json')
    totals = [sum(v[k] for v in plan.values()) for k in ('sources','websocket_groups')]
    check(totals==[148,37] and sum(len(v['markets']) for v in plan.values())==8,'unexpected capture plan')
    result['matrix'] = dict(markets=8,sources=148,groups=37,targets=116)
    legacy = read(ROOT/'review/original_tests.json')
    for folder,minimum in SUITES:
        name = folder.split('/')[0]
        execute(out,result,name,'-m','unittest','discover','-v','-s',folder)
        log = (out/(name+'.log')).read_text()
        n = int(re.search(r'Ran (\d+) tests',log)[1])
        passed = set(re.findall(r'^test_\w+ \(([^)]+)\)',log,re.M))
        check(len(legacy[name])==minimum and set(legacy[name])<=passed,folder+' lost baseline tests')
        check(n>=minimum and 'skipped=' not in log,folder+' missing tests')
        if folder=='tests':
            check('test_fixed_native_records' in log and 'test_forks' in log,'missing integration tests')
        result['tests'][name] = n
    execute(out,result,'reproduce','review/reproduce.py')
    observed = read(out/'reproduce.json')
    check(len(observed)==8,'missing observations')
    if result['batch']>=4:
        expected = read(ROOT/'review/results/batch3.json')['observations']
        check(observed==expected,'fixed incident results changed')
    result['observations_sha256'] = business_hash(observed,out)


def business_hash(value, out):
    # 保留逐組數值、路徑與原因，僅替換每次隔離目錄的絕對前綴。
    data = json.dumps(value,sort_keys=True,ensure_ascii=False).replace(str(out),'$TEST').replace(str(ROOT),'$STEP2')
    return hashlib.sha256(data.encode()).hexdigest()


def normalize(out,result,base,workers):
    # 每批都對原始已凍結樣本驗證相對路徑、內容、警告及列數。
    name = f'normalize-{workers}'
    root = out/name/'binance'
    execute(out,result,name,'02_normalize_tardis/02_normalize_tardis.py','--exchange','binance',
            '--input',RAW,'--output',root,'--binance-workers',workers)
    report = read(root/'normalization_report.json')
    original = read(ROOT/CSV/'normalization_report.json')
    for key in ('status','raw_records','rows','timestamp_ranges','mapper_issues','warning_count','receive_time_fallbacks'):
        check(report[key]==original[key],f'{name} changed {key}')
    actual = {str(p.relative_to(root)):sha(p) for p in root.rglob('*.csv')}
    expected = {str(Path(p).relative_to(CSV)):h for p,h in base['csv'].items() if p.endswith('.csv')}
    check(actual==expected and len(actual)==32,name+' CSV checksum mismatch')
    if result['batch']>=3:
        receipts = {p:item['sha256'] for p,item in report['csv_receipts'].items()}
        check(receipts==actual,'incorrect CSV delivery receipts')
    result['sample'] = dict(raw=report['raw_records'],rows=sum(report['rows'].values()),sha256=actual,
                            issues=report['mapper_issues'],warning_count=report['warning_count'])
    result['runs'][name]['records_s'] = report['raw_records']/result['runs'][name]['seconds']


def compare(out,result,jobs,limit):
    # 已凍結 CSV 作本機對照，只驗證內部一致性，不宣稱完成外部全日核對。
    name = f'compare-{jobs}-{limit}'
    execute(out,result,name,'03_compare/03_compare_tardis.py','--ours',out/'normalize-1/binance',
            '--tardis',CSV,'--date','2026-12-04','--output',out/name,'--jobs',jobs,'--book-ticker-max-keys',limit)
    report = read(out/name/'comparison.json')
    pairs = report['results']
    check(len(pairs)==32 and not report['invalid_pairs'],'unexpected pair count')
    trades = events = 0
    for row in pairs:
        n = row['ours']['rows']
        check(n==row['tardis']['rows'],'asymmetric rows')
        if row['type']=='trades':
            check(n==row['shared_trade_ids']==row['ids_with_matching_content'],'trade mismatch')
            trades += n
        else:
            check(n==row['exact_event_rows_matched'],'event mismatch')
            events += n
    check(trades+events==453041,'incorrect denominators')
    metrics = dict(trade_ids=trades,events=events,summary=report['coverage_by_market_type'],
                   pairs_sha256=business_hash(pairs,out),quality=report.get('quality'))
    if result['batch']==5:
        expected = dict(hits=0,scanned=32) if jobs==1 else dict(hits=32,scanned=0)
        check(report['reference_index']==expected,'reference version mismatch')
        result['runs'][name]['reference_index'] = expected
    check(result.setdefault('compared',metrics)==metrics,'parallel results differ')


def differences(out,result):
    # 同一個版本索引上抽查成交與一檔，比較完整匯出和抽樣雙向差額。
    result['differences'] = {}
    for market,target in [('binance-futures','trades'),('binance','book_ticker')]:
        common = ['03_compare/export_pair_differences.py','--ours',out/'normalize-1/binance',
                  '--tardis',CSV,'--date','2026-12-04','--market',market,'--channel',target,'--symbol','BTCUSDT',
                  '--reference-index',out/'.tardis-event-days.sqlite','--require-normalization-report']
        sample = 'sample-'+target
        execute(out,result,sample,*common,'--sample',3)
        data = read(out/(sample+'.json'))
        check(data['differences']==dict(ours={},tardis={}),sample+' unexpected difference')
        path = out/(target+'.csv.gz')
        execute(out,result,'export-'+target,*common,'--output',path)
        with gzip.open(path,'rt') as f:
            check(f.readline().startswith('source,reason,unmatched_count,') and not f.read(),'unexpected export')
        check(data['inputs']['ours']['rows']==data['inputs']['tardis']['rows']>0,sample+' missing data')
        result['differences'][target] = dict(rows=data['inputs']['ours']['rows'],unmatched=0)


def reproducible(result,previous):
    # 相同輸入連續執行兩次，時間及記憶體另行評估。
    keys = ['base','batch','program_versions','tests','matrix','sample','compared','observations_sha256','inputs_unchanged']
    if result['batch']==5:
        keys.append('differences')
    data = {k:result[k] for k in keys}
    result['business_sha256'] = hashlib.sha256(json.dumps(data,sort_keys=True).encode()).hexdigest()
    if previous:
        other = read(previous)
        check(other['status']=='PASS' and other['business_sha256']==result['business_sha256'],
              'previous offline verification differs')
        check(all(result[k]==other[k] for k in keys),'business data changed')
        result['repeat'] = dict(status='PASS',previous_sha256=sha(previous))


def verify(args,out,result):
    # 每批採用同一比較基準，完整模式另開四個商品 worker 及三個記憶體設定。
    base = read(args.baseline)
    result['program_versions'] = program_versions()
    guard(base)
    try:
        suites(out,result)
        for n in ([1,2,4] if args.batch==5 else [1,2]):
            normalize(out,result,base,n)
        for n,limit in ([(1,1000),(2,50000),(4,1000000)] if args.batch==5 else [(2,50000)]):
            compare(out,result,n,limit)
        if args.batch==5:
            differences(out,result)
    finally:
        guard(base)
    check(result['program_versions']==program_versions(),'code changed during acceptance')
    result['inputs_unchanged'] = True
    reproducible(result,args.previous)
    result['status'] = 'PASS'


def main():
    # 失敗也保存診斷紀錄，環境缺件與程式錯誤分開標記。
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--batch',type=int,choices=range(1,6),default=5)
    p.add_argument('--output',type=Path,required=True)
    p.add_argument('--baseline',type=Path,default=BASE)
    p.add_argument('--previous',type=Path,help='前一次同批成功執行的 summary.json，用於連續驗收')
    args = p.parse_args()
    out = args.output.resolve()
    out.mkdir(parents=True,exist_ok=False)
    result = dict(batch=args.batch,status='FAIL',runs={},tests={},server='SERVER_PENDING',
                  python=sys.version,base='8e7bdfb')
    try:
        verify(args,out,result)
    except Exception as exc:
        if isinstance(exc,FileNotFoundError):
            result['status'] = 'BLOCKED'
        result['error'] = str(exc)
        traceback.print_exc()
    (out/'summary.json').write_text(json.dumps(result,indent=2,ensure_ascii=False,sort_keys=True)+'\n')
    print(result['status'],out,result['tests'])
    return int(result['status']!='PASS')


if __name__=='__main__':
    sys.exit(main())
