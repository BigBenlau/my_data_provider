"""比較 Step2 三次測量，保留原值，列出須複查的指標。"""
import argparse
import json
from pathlib import Path
from statistics import median


def read(path):
    # 以獨立子程序原始數據計算，拒絕少跑或以摘要代替。
    return json.loads(path.read_bytes())


def metrics(rows):
    # 所有速度、延遲、磁碟與記憶體指標分別取中位數。
    if len(rows)!=3:
        raise ValueError('expected three independent runs')
    return {key:median(row[key] for row in rows) for key,v in rows[0].items() if type(v) in (int,float)}


def summarize(before, after):
    # 正號代表數字增加，吞吐量下降與其他成本增加才進入強制複查。
    a,b = metrics(before),metrics(after)
    changes = {k:round((b[k]/v-1)*100,3) for k,v in a.items() if v}
    review = [k for k,x in changes.items() if (-x if k in ('events_s','records_s') else x)>=10]
    return dict(before=a,after=b,change_pct=changes,review=review,runs=dict(before=before,after=after))


def pipeline(left, right):
    # 比較三種重播的所有 CSV 和兩種對帳的雙向統計。
    old,new = (read(d/'performance.json')['runs'] for d in (left,right))
    result = {}
    for name in ('depth','revisions','binance','cold','warm'):
        rows = old[name]+new[name]
        if len({(v['records'],v['business_sha256']) for v in rows})!=1:
            raise ValueError(f'business results changed: {name}')
        result[name] = summarize(old[name],new[name])
    return result


def capture(root):
    # 逐個來源核對順序及內容，僅在最外層保存一次完整摘要表。
    source = {}
    result = {}
    for speed in (1,6):
        sets = []
        for side in ('base','head'):
            rows = [read(root/f'{side}-{speed}-{i}.json') for i in range(1,4)]
            for row in rows:
                sha = row.pop('source_sha256')
                if not source:
                    source = sha
                if not sha or sha!=source or not row['matching'] or row['speed']!=speed or row['events']!=482871:
                    raise ValueError('capture evidence mismatch')
                if row['mode']!='planned' or row['groups']!=12:
                    raise ValueError('capture grouping changed')
            sets.append(rows)
        result[f'capture_{speed}x'] = summarize(*sets)
    return result,source


def main():
    # 不覆寫先前證據，複查條目留待結合環境、分布及重測判斷。
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ('before','after','paired','output'):
        parser.add_argument('--'+option,type=Path,required=True)
    args = parser.parse_args()
    cases,source = capture(args.paired)
    cases.update(pipeline(args.before,args.after))
    result = dict(repetitions=3,statistic='median',threshold_pct=10,source_sha256=source,
                  checksums_matched=True,cases=cases,review={k:v['review'] for k,v in cases.items() if v['review']})
    with args.output.open('x') as f:
        json.dump(result,f,indent=2,sort_keys=True)
        f.write('\n')
    print(json.dumps(result['review']))


if __name__=='__main__':
    main()
