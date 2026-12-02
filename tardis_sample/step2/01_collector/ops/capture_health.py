"""獨立檢查 A/B 實際收訊、REST 成功及歸檔；Docker 探針可啟用單席受控修復。"""
import argparse
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import sys
import time

# 可由容器的獨立 healthcheck 直接呼叫。
if not __package__:
    sys.path.insert(0,str(Path(__file__).resolve().parents[2]))
    __package__ = '01_collector.ops'

from .ws_health import check


def rest_issues(root, config, now):
    # 同出口 REST 任一席位成功都有效；有租約而從未成功的請求不能當成健康。
    uri = (root/'_state/schedule.sqlite').resolve().as_uri()+'?mode=ro'
    issues = []
    with closing(sqlite3.connect(uri,uri=True)) as db:
        query = ('SELECT jobs.id,interval,due,last_success FROM jobs LEFT JOIN progress USING(id)')
        for name, interval, due, last in db.execute(query):
            grace = max(config['rest_timeout'] * 2, config['redundancy']['worker_timeout'])
            if last is None and due is not None:
                issues.append(f'{name}: waiting for first REST success')
            elif interval and last and now-last > interval+grace:
                issues.append(f'{name}: REST response overdue')
    return issues


def inspect(root, slot=None, archive_only=False, max_age=900, repair=False):
    # 只開啟狀態檔與資料庫的唯讀連線，檢查程序不會領取配額或鎖住行情。
    now = time.time()
    if archive_only:
        job = json.loads((root/'_state/archive-health.json').read_bytes())
        if not job['ok'] or job.get('waiting_for') or now-job['updated'] > max_age:
            return [f'archive job late, failed, or waiting for worker: {job}']
        maintenance = job.get('index_maintenance',{})
        if maintenance.get('cold_error'):
            return [f"history index copy failed: {maintenance['cold_error']}"]
        if job.get('blocked_by_frontier_us') and now-job['oldest_blocked_receive_us']/1e6>max_age:
            return [f"mature input blocked by receive frontier: {job['blocked_by_frontier_us']}"]
        for who in ('A','B'):
            mark = json.loads((root/'workers'/who/'sealed.json').read_bytes())
            if not mark['stopped'] and now-mark['boundary'] > max_age:
                return [f'{who}: segment sealing stalled']
        return []
    config = json.loads((root/'manifest.json').read_bytes())['config']
    issues = check(root,config,slot,now,repair)
    return issues + rest_issues(root,config,now)


def main():
    # 讓 Docker 或外部監控同時取得退出碼與具體受影響來源。
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input',required=True,type=Path)
    parser.add_argument('--slot',choices=['A','B'])
    parser.add_argument('--archive',action='store_true')
    parser.add_argument('--repair',action='store_true',help='Docker 席位探針可啟動單一候選連線修復')
    parser.add_argument('--max-age',type=int,default=900)
    args = parser.parse_args()
    if args.repair and (not args.slot or args.archive):
        parser.error('--repair requires --slot A or B')
    try:
        issues = inspect(args.input,args.slot,args.archive,args.max_age,args.repair)
    except (OSError,ValueError,KeyError,sqlite3.Error) as exc:
        issues = [str(exc)]
    print(json.dumps(dict(healthy=not issues,issues=issues),ensure_ascii=False))
    return int(bool(issues))


if __name__ == '__main__':
    raise SystemExit(main())
