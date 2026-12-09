"""固定 server 盤點，提供相同清單可重跑的預覽與逐交易所發布。"""
import gzip
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

from common.protocol import FAMILIES
from ..audit.check import changes
from ..audit.inputs import targets
from ..lib.inventory import READ_ERRORS, relative, scan
from ..lib.report import summarize
from .archive import live_item, publish, stock


def arguments(commands):
    # 初次執行寫好凍結清單。相同參數加 --apply 只發布該份清單可證明的資料。
    cli = commands.add_parser('consolidate',help='將歷史及交接重疊整理成固定 merged 入口')
    cli.add_argument('--root',type=Path,default=Path('01_collector/output/raw'))
    cli.add_argument('--plan',type=Path,default=Path('raw_history/output/history-plan.json.gz'))
    cli.add_argument('--exchange',nargs='+',choices=sorted(FAMILIES),default=sorted(FAMILIES))
    cli.add_argument('--apply',action='store_true',help='完成驗證後發布每家的相對連結')


def load_plan(args):
    # 只在採集主機上建立新盤點，既有的 server 報告也可直接提供給本機預覽。
    path = args.plan
    if not path.exists():
        if args.apply:
            raise ValueError('preview first to freeze a server inventory at --plan')
        data = summarize(args.root,scan(args.root,sample=True))
        if not data['runs']:
            raise ValueError('no raw runs found')
        path.parent.mkdir(parents=True,exist_ok=True)
        with NamedTemporaryFile(dir=path.parent) as tmp:
            with gzip.open(tmp,'wt',encoding='utf8') as stream:
                json.dump(data,stream,ensure_ascii=False)
            tmp.flush()
            os.fsync(tmp.fileno())
            os.link(tmp.name,path)
    with gzip.open(path,'rt',encoding='utf8') as stream:
        report = json.load(stream)
    if Path(report['root']).resolve() != args.root.resolve():
        raise ValueError('inventory root differs from --root; run from the step2 directory')
    return report


def run(args):
    # 逐家發布。一家的輸入故障不會撤掉其他家已驗證的成品，失敗原因保留在結果中。
    report = load_plan(args)
    result = dict(mode='publish' if args.apply else 'preview', inventory_utc=report['created_utc'],
                  plan=relative(args.plan),exchanges={},errors={},unassigned_inputs=[
                      r for r in report['runs'] if r.get('exchange') not in FAMILIES])
    for family in dict.fromkeys(args.exchange):
        try:
            fixed = live_item(report,family)
            items = [r for r in report['runs'] if r.get('exchange')==family]
            row = result['exchanges'][family] = dict(stock=stock(items),live_run_id=fixed['run_id'],
                    live_verified_seq=fixed['through_seq'],selected_lanes=len(list(targets(report,[family]))))
            if report.get('active'):
                retired = [r for r in items if r is not fixed and not any(Path(p).parent==Path(report['active'])
                           for p in [r['path'],*r.get('aliases',[])])]
                row['prior_directories'] = stock(retired)
            if family=='okx':
                row['source_versions'] = [dict(path=d['path'],configured=d['count'],missing=len(d['new']),
                                               old_only=len(d['old'])) for d in changes(report,[family])]
            if args.apply:
                path, view = publish(report,family)
                row.update(history=path,entry=str(Path(report['root'])/'merged'/family),
                           cut_seq=view['cut']['seq'],counts=view['counts'],gap_counts=view['gap_counts'])
        except READ_ERRORS as exc:
            result['errors'][family] = str(exc)
    print(json.dumps(result,ensure_ascii=False,indent=2))
    return int(bool(result['errors']))
