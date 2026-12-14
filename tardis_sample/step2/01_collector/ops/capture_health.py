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
from ..runtime.state import read


def rest_issues(root, config, now, *, handover=False):
    # 同出口 REST 任一席位成功都有效；有租約而從未成功的請求不能當成健康。
    from ..storage.segments.cohorts import schedule_path
    uri = schedule_path(root).resolve().as_uri()+'?mode=ro'
    issues = []
    with closing(sqlite3.connect(uri,uri=True)) as db:
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='snapshot_health'").fetchone():
            rows = db.execute('SELECT id,success,joined FROM snapshot_health WHERE success IS NOT NULL AND joined IS NOT 1')
            for name,success,joined in rows:
                market,symbol,_ = name.split('/')
                cfg = config.get('market_settings',{}).get(market,{})
                if (symbol in cfg.get('symbols',[]) and any(ch.startswith('depth@') for ch in cfg['channels'])
                        and (handover or joined==0 or now-success>20)):
                    issues.append(f'{name}: waiting for snapshot boundary evidence')
        query = ('SELECT jobs.id,interval,due,last_success FROM jobs LEFT JOIN progress USING(id)')
        for name, interval, due, last in db.execute(query):
            grace = max(config['rest_timeout'] * 2, config['redundancy']['worker_timeout'])
            if last is None and due is not None:
                issues.append(f'{name}: waiting for first REST success')
            elif interval and last and now-last > interval+grace:
                issues.append(f'{name}: REST response overdue')
    return issues


def archive_issues(root, now=None, max_age=900):
    # 完整輪次與批內進度各自保留。磁碟錯誤、過期的排序水位及停封的席位優先回報。
    job = read(root/'_state/archive-health.json')
    checked = time.time() if now is None else now
    if not isinstance(job, dict) or (job and type(job.get('ok')) is not bool):
        return ['invalid archive health report']
    if job and not job['ok']:
        return [f"archive job failed: {job.get('error', 'unknown error')}"]
    if job.get('blocked_by_frontier_us') and checked-job['oldest_blocked_receive_us']/1e6 > max_age:
        return [f"mature input blocked by receive frontier: {job['blocked_by_frontier_us']}"]
    registry = read(root/'_state/cohorts.json')
    folders = [root/'inputs'/n for n in registry.values()] if registry else [root]
    for folder,slot in ((f,s) for f in folders for s in ('A','B')):
        mark = read(folder/'workers'/slot/'sealed.json')
        if not mark:
            return [f'{folder.name}/{slot}: waiting for first sealed segment']
        if not mark['stopped'] and checked-mark['boundary'] > max_age:
            return [f'{folder.name}/{slot}: segment sealing stalled']
    finished = job.get('updated', 0)
    if job and (type(finished) not in (int, float) or finished <= 0):
        return ['invalid archive completion timestamp']
    if job and not job.get('waiting_for') and 0 <= checked - finished <= max_age:
        return []
    progress = read(root/'_state/archive-progress.json')
    checked = time.time() if now is None else now
    updated = progress.get('updated') if isinstance(progress, dict) else None
    if (type(updated) in (int, float) and updated > finished and 0 <= checked - updated <= max_age
            and progress.get('phase') in ('merge','archive','recheck','cleanup')
            and type(progress.get('seq')) is int and progress['seq'] > 0
            and progress.get('run_id') and progress['run_id'] == read(root/'manifest.json').get('run_id')):
        return []
    if job.get('waiting_for'):
        return [f"archive waiting for sealed workers: {job['waiting_for']}"]
    return [f"no recent archive completion or progress within {max_age}s (verified_seq={job.get('verified_through_seq')})"]


def inspect(root, slot=None, archive_only=False, max_age=900, repair=False):
    # 探針只讀取歸檔狀態；席位的受控修復另由修復模式啟用。
    if archive_only:
        return archive_issues(root, max_age=max_age)
    now = time.time()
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
