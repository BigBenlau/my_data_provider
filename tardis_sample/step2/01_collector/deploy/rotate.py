"""從 cron 推進固定 A/B 的批次交接與工作庫回收，重啟後沿用同一個接手批次。"""
import os
from pathlib import Path
import sqlite3
import subprocess
import time

from common.channel_archive import archive_db, read_catalog
from common.protocol import FAMILIES
from ..ops import batch_docker as engine
from ..ops.capture_health import archive_issues, rest_issues
from ..ops.ws_health import snapshot
from ..runtime.network.handshake import legacy_window
from ..runtime.network.transport import adapter
from ..runtime.redundancy import COLLECTOR_ROOT, code_version, fingerprint, group_config, identity, load_settings, source_inventory
from ..runtime.state import new_run_id, publish, publish_deployment, read, read_deployment
from ..storage.archive.reclaim import connect
from ..storage.archive.retention import sync_directory
from ..storage.segments.cohorts import archive_root, delivered, retire, schedule_path
from .launch import batch_directory, compose_up, layout
from .handover import worker_issues
from .snapshot import save

ERRORS = (OSError, ValueError, KeyError, RuntimeError, sqlite3.Error, subprocess.CalledProcessError)


def begin(old, parent, forced, hours):
    # 先核對舊批的五個市場範圍與 Docker 資料掛載，持久記錄交接意圖後才啟動新批。
    manifests = {ex:read(old/ex/'manifest.json') for ex in FAMILIES}
    for ex,m in manifests.items():
        if (m.get('status')!='running' or m.get('capture_mode')!='sealed_workers' or not m.get('run_id')
                or m.get('archive_layout_version') not in (1,2) or m.get('config',{}).get('family')!=ex
                or (old/ex/'_state/cold.json').exists()):
            raise ValueError(f'{old/ex}: expected a running, single-directory fixed A/B run')
    due = min(m['started_us'] for m in manifests.values())/1e6 + hours*3600
    if not forced and time.time()<due:
        return dict(status='collecting',active=os.path.relpath(old),next_rotation=due)
    release = read(old/'release.json')
    settings = load_settings(old/'settings.json' if release and not forced else None)
    expected = {}
    for ex,m in manifests.items():
        cfg = group_config(ex,settings=settings)
        missing = source_inventory(m['config']).keys() - source_inventory(cfg).keys()
        if missing:
            raise ValueError(f'{ex}: replacement omits {sorted(missing)}')
        expected[ex] = identity(cfg)
    roles = engine.register(old,manifests)
    code = code_version()
    images = {r['merge']['image'] for r in roles.values()}
    reuse = len(images)==1 and all(m['identity']['code_hash']==code for m in manifests.values())
    families = {ex:dict(old_id=m['run_id'],expected=expected[ex],roles=roles[ex],phase='overlap') for ex,m in manifests.items()}
    job = dict(old=str(old),new=str(parent/new_run_id()),code=code,settings=settings,
               image=images.pop() if reuse else None,families=families)
    if all(m.get('archive_id') for m in manifests.values()):
        job['stagger'] = True
        for ex,record in families.items():
            record.update(phase='queued',overlap_seconds=600,
                          due=0 if forced else manifests[ex]['started_us']/1e6+hours*3600)
    if any(record['expected']['code_hash'] != code for record in families.values()):
        raise ValueError('capture source changed while planning rotation; retry after checkout completes')
    job['controller'] = save(parent, code)
    publish_deployment(parent/'.rotation.json',job)
    return job


def launch(job, path):
    # 首次建置後固定實際映像 ID，之後同一 checkout 每日輪換免重建。
    new = Path(job['new'])
    if job.get('stagger'):
        return launch_next(job,path)
    if job.get('launched'):
        services = engine.containers()
        missing = [ex for ex in job['families'] if len(roles:=engine.running_roles(new,ex,services,job['project']))!=3
                   or not all(v['running'] for v in roles.values())]
        if missing and compose_up(new,job['project'],missing,job['image']):
            raise RuntimeError('could not resume replacement containers')
        return
    if code_version()!=job['code']:
        raise ValueError('checkout changed during initial launch; restore the release used to start this rotation')
    root,project = batch_directory(path.parent/'.active-run.json',new,job['settings'],controller=job.get('controller'))
    layout(root,job['families'],job['settings'],previous=Path(job['old']))
    for ex,record in job['families'].items():
        if read(Path(job['old'])/ex/'manifest.json').get('archive_id'):
            continue
        legacy_window(schedule_path(root/ex),253402300799)
        record['legacy_quota'] = True
    if compose_up(root,project,job['families'],job['image']):
        raise RuntimeError(f'could not launch replacement {root}')
    image = job['image'] or engine.docker('image','inspect','--format','{{.Id}}',project+'-collector').strip()
    release = read_deployment(root/'release.json')
    publish_deployment(root/'release.json',dict(release,image=image,previous=job['old']))
    job.update(image=image,project=project,launched=True)
    publish_deployment(path,job)


def launch_next(job, path):
    # 正常每天只附加一家，先起雙席再等交付。尚未輪到的交易所不登記空水位。
    from .launch import build_image
    if job['code']!=code_version():
        raise ValueError('checkout changed during staggered rotation')
    pending = [(v['due'],ex) for ex,v in job['families'].items() if v['phase']!='complete']
    if not pending:
        return
    due,ex = min(pending)
    record = job['families'][ex]
    if record['phase']!='queued' or time.time()<due:
        return
    root,project = batch_directory(path.parent/'.active-run.json',Path(job['new']),job['settings'],controller=job.get('controller'))
    image = job.get('image') or build_image(root,project)
    job.update(project=project,image=image)
    publish_deployment(path,job)
    layout(root,[ex],job['settings'],previous=Path(job['old']))
    release = read_deployment(root/'release.json')
    publish_deployment(root/'release.json',dict(release,image=image,previous=job['old']))
    if compose_up(root,project,[ex],image,replace=record['roles']['merge']['image']!=image):
        raise RuntimeError(f'{ex}: failed to launch replacement')
    record.update(phase='overlap')
    publish_deployment(path,job)


def overlap_issues(root, record, manifest, now, roles):
    # 新席位重啟後重新計算觀察期，只接受本次的身分及封段，拒絕錯誤掛載或 root。
    issues = []
    user = f'{os.getuid()}:{os.getgid()}'
    verified = read(archive_root(root)/'_state/archive-health.json').get('verified_inputs',{})
    if any(r['user']!=user for r in roles.values()):
        issues.append('unexpected replacement container user')
    for slot in ('A','B'):
        state = read(root/'workers'/slot/'health.json')
        # 新席重啟後，舊程序已驗證的序號不能證明這次交付。舊版心跳沒有此欄位。
        if 'first_market_delivery' in state:
            first_seq = state['first_market_delivery']
            if not first_seq or first_seq>verified.get(manifest['run_id']+'/'+slot,0):
                issues.append(f'{slot}: awaiting verified delivery from this worker process')
        first = state.get('first_market_us',state.get('started',0)*1e6)
        if not first or not state.get('started') or now-max(first/1e6,state['started']) < record['overlap_seconds']:
            issues.append(f'{slot}: waiting for ten minutes of overlapping capture')
    if archive_root(root).joinpath('manifest.json').is_file():
        if read(archive_root(root)/'manifest.json').get('run_id') != manifest['archive_id']:
            raise ValueError('wrong continuous archive')
    return issues


def readiness(root, family, job, record):
    # 當次 Docker 狀態、REST 成功、兩席 WS 與可攜歸檔收據都通過才允許停舊席位。
    roles = engine.running_roles(root,family,engine.containers(),job['project'])
    issues = []
    for slot in ('A','B','merge'):
        role = roles.get(slot,{})
        if not role.get('running') or role.get('health')!='healthy' or role.get('image')!=job['image']:
            issues.append(f"{slot}: replacement container {role.get('health') or 'missing or starting'} on {role.get('image')}")
    if issues:
        return issues
    root = root/family
    m = read(root/'manifest.json')
    if not m:
        return ['waiting for replacement manifest']
    cfg = m['config']
    config_hash = fingerprint({k:v for k,v in cfg.items() if k!='config_hash'})
    if (m.get('identity')!=record['expected'] or m['identity']['config_hash']!=config_hash
            or cfg['family']!=family or m.get('status')!='running' or not m.get('run_id')
            or m['run_id']==record['old_id'] or m.get('archive_layout_version')!=2):
        raise ValueError(f'{root}: replacement manifest identity mismatch')
    archive = archive_root(root) if m.get('archive_id') else root
    issues = worker_issues(root,cfg,m)
    now = time.time()
    issues.extend(archive_issues(archive,now))
    if record.get('overlap_seconds'):
        issues.extend(overlap_issues(root,record,m,now,roles))
    expected_rest = {name for name,feed in source_inventory(cfg).items()
                     if (policy:=adapter(feed['exchange']).rest_policy) and feed['channel'] in policy.channels}
    if expected_rest:
        issues.extend(rest_issues(root,cfg,now))
        with connect(schedule_path(root)) as db:
            since = m['started_us']/1e6 if m.get('archive_id') else 0
            successful = {n for n, in db.execute('SELECT id FROM progress JOIN jobs USING(id) WHERE last_success>0 '
                                                'AND (interval IS NULL OR last_success>=?)',(since,))}
        issues.extend(f'waiting for first REST success: {name}' for name in sorted(expected_rest-successful))
    report = read(archive/'_state/archive-health.json')
    seq = report.get('verified_through_seq',0)
    if report.get('ok') is not True or report.get('waiting_for') or seq<=0:
        issues.append('waiting for first verified archive')
    else:
        if m.get('archive_id'):
            issues.extend(delivered(archive,m,seq))
        with read_catalog(archive_db(archive),m.get('archive_id',m['run_id'])) as db:
            end, = db.execute('SELECT coalesce(max(last),0) FROM sources').fetchone()
            if end<seq:
                issues.append('archive catalog does not cover reported sequence')
    return issues


def advance(job, ex, record):
    # 每家獨立交接及結案；在操作舊容器前核對不可變批次、掛載及續跑階段。
    root = Path(job['old'])/ex
    manifest = read(root/'manifest.json')
    if manifest.get('run_id')!=record['old_id']:
        raise ValueError(f'{root}: old manifest changed')
    roles = record['roles']
    project = roles['A']['project']
    present = engine.seats(root.parent,ex,engine.containers(project),project)
    if any(r['id']!=roles[slot]['id'] for slot,r in present.items()):
        raise ValueError(f'{root}: old container was replaced during handover')
    if record['phase']=='finalized' and any(r['running'] for r in present.values()):
        raise ValueError(f'{root}: finalized capture restarted')
    if record['phase']=='buffer' and any(present.get(s,{}).get('running') for s in ('A','B')):
        record['phase'] = 'overlap'
    if record['phase']=='overlap':
        issues = readiness(Path(job['new']),ex,job,record)
        if issues:
            return issues
        engine.stop([roles['A'],roles['B']])
        for slot in ('A','B'):
            mark = read(root/'workers'/slot/'sealed.json')
            if mark.get('stopped') is not True or mark.get('run_id')!=record['old_id'] or mark.get('worker')!=slot:
                raise ValueError(f'{ex}/{slot}: graceful stop has not sealed the old run')
        if manifest.get('archive_id'):
            publish(root/'retiring.json',dict(run_id=manifest['run_id']))
        record.update(phase='buffer',after=time.time()+300)
        return []
    if time.time()<record['after']:
        return ['waiting for 300-second seal buffer']
    if manifest.get('archive_id'):
        if not read(root/'_state/reclaim.json') and any((root/'workers'/s/'pending.json').exists() or
                any((root/'workers'/s).glob('*.ready')) for s in ('A','B')):
            return ['awaiting verified final segment']
        receipt = retire(root)
        engine.remove_stopped({s:roles[s] for s in ('A','B')})
        record.update(phase='complete',removed_bytes=receipt['removed_bytes'])
        return []
    return finish_previous(job,ex,record,root,roles)


def finalized_count(root, record):
    # 程序正常退出或一輪合併成功仍不足以結案。正式筆數與最後一輪歸檔驗證必須相符。
    manifest = read(root/'manifest.json')
    if manifest.get('run_id')!=record['old_id'] or manifest.get('status') not in ('running','stopped'):
        raise ValueError(f'{root}: original capture identity or status changed')
    report = read(root/'_state/archive-health.json')
    total = manifest.get('raw_records')
    if (manifest['status']=='stopped' and type(total) is int and total>=0
            and report.get('ok') is True and report.get('verified_through_seq')==total):
        return total


def finalize_previous(root, record):
    # 停收後只結案舊寫入者。這步不停止任何 worker，也不授權回收工作庫。
    count = finalized_count(root,record)
    if record['phase']=='finalized':
        if count is None or count!=record['finalized_seq']:
            raise ValueError(f'{root}: original finalization receipt changed')
        return count
    merger = record['roles']['merge']
    engine.stop([merger])
    if count is None:
        if read(root/'_state/reclaim.json'):
            raise ValueError(f'{root}: reclamation without verified finalization')
        engine.offline(root,merger['image'],merger['user'],'merge-once','--buffer-seconds','300','--finalize')
        count = finalized_count(root,record)
        if count is None:
            raise ValueError(f'{root}: original finalization not verified')
    record.update(phase='finalized',finalized_seq=count)
    return count


def finish_previous(job, ex, record, root, roles):
    # 歸檔讀完舊批且收據吻合才回收。結案映像與回收映像仍使用原部署的 UID。
    count = finalize_previous(root,record)
    receipt = read(root/'_state/reclaim.json')
    merger = roles['merge']
    replacement = Path(job['new'])/ex
    archive_id = read(replacement/'manifest.json').get('archive_id')
    if archive_id or record.get('legacy_archive_id') or record.get('legacy_quota'):
        archive = archive_root(replacement)
        published = read(archive/'manifest.json')
        if (not archive_id or archive_id!=record.get('legacy_archive_id',archive_id)
                or published.get('run_id')!=archive_id or published.get('predecessor',{}).get('run_id')!=record['old_id']):
            raise ValueError(f'{ex}: replacement archive identity changed')
        proof = read(archive/'_state/predecessor-complete.json')
        if proof.get('run_id')!=record['old_id'] or proof.get('last')!=count:
            return ['waiting for verified predecessor archive references']
    if receipt.get('status')!='complete':
        engine.offline(root,job['image'],merger['user'],'reclaim')
        receipt = read(root/'_state/reclaim.json')
    if receipt.get('status')!='complete' or receipt.get('run_id')!=record['old_id']:
        raise ValueError(f'{root}: missing completed reclamation receipt')
    engine.remove_stopped(roles)
    if record.get('legacy_quota'):
        legacy_window(schedule_path(replacement),time.time()+300)
    record.update(phase='complete',removed_bytes=receipt['removed_bytes'])
    return []


def select_job(parent, previous, hours):
    # 只有新一輪才按目前 checkout 選定設定、程式與候選批次，重送已完成的指定批次維持冪等。
    if hours<=0:
        raise ValueError('--hours must be positive')
    active = read_deployment(parent/'.active-run.json').get('path')
    if previous:
        previous = str(Path(previous).resolve())
        if active and active!=previous:
            if read_deployment(Path(active)/'release.json').get('previous')==previous:
                return dict(status='complete',old=os.path.relpath(previous),new=os.path.relpath(active))
            raise ValueError('--from differs from the active batch; use rotate without --from to continue')
    if not (previous or active):
        raise ValueError('no active batch; use start or rotate --from EXISTING_BATCH')
    return begin(Path(previous or active).resolve(),parent,bool(previous),hours)


def tick(parent, previous, hours):
    # 鎖內只推進已登記的一輪。寫入日誌與 active 指標的順序允許任一步中斷後重跑。
    journal,pointer = parent/'.rotation.json',parent/'.active-run.json'
    job = read_deployment(journal)
    active = read_deployment(pointer).get('path')
    if job.get('upgrade'):
        from .upgrade import resume
        return resume(parent,job)
    if job.get('code') and job['code']!=code_version():
        raise ValueError('rotation controller fingerprint mismatch; restore the registered deployment')
    if hours<=0:
        raise ValueError('--hours must be positive')
    if previous and job['old']!=str(Path(previous).resolve()):
        raise ValueError('--from differs from the active batch; use rotate without --from to continue')
    if active and active not in (job['old'],job['new']):
        raise ValueError('active batch changed during handover')
    launch(job,journal)
    errors = {}
    for ex,record in job['families'].items():
        if record['phase'] not in ('complete','queued'):
            try:
                record['waiting'] = advance(job,ex,record)
            except ERRORS as exc:
                errors[ex] = str(exc)
                record['waiting'] = [str(exc)]
            publish_deployment(journal,job)
    result = dict(status='handover',old=os.path.relpath(job['old']),new=os.path.relpath(job['new']),
                  exchanges={ex:{k:v for k,v in r.items() if k in ('phase','after','waiting','removed_bytes')}
                             for ex,r in job['families'].items()},errors=errors)
    if all(r['phase']=='complete' for r in job['families'].values()):
        engine.remove_network(next(iter(job['families'].values()))['roles']['A']['project'])
        publish_deployment(pointer,dict(path=job['new']))
        journal.unlink()
        sync_directory(parent)
        result['status'] = 'complete'
    return result


def verify_empty(old, new, merged, job):
    # 僅允許首次升級尚未採集的候選，歷史收據可重建，任何新行情都必須保留原位。
    if {p.name for p in merged.iterdir()} != set(FAMILIES):
        raise ValueError('unexpected continuous archive layout')
    for ex in FAMILIES:
        root = merged/ex
        source = root/'inputs'/new.name
        prior = read(old/ex/'manifest.json')
        info = read(root/'manifest.json').get('predecessor',{})
        if (prior.get('archive_id') or prior.get('status')!='running' or prior['run_id']!=job['families'][ex]['old_id']
                or info.get('run_id')!=prior['run_id'] or (new/ex).resolve()!=source
                or list((root/'inputs').iterdir())!=[source] or not (source/'manifest.json').is_file()):
            raise ValueError(f'{ex}: inconsistent bootstrap identity')
        if ((source/'_spool').exists() or any(p.name!='capture.lock' for p in (source/'workers').glob('*/*'))
                or any((root/'archive').glob('*.gz')) or any((root/'raw').rglob('*.jsonl*'))):
            raise ValueError(f'{ex}: candidate already has data')


def retry_empty(parent, previous, hours):
    # 明確指定舊批，兩次確認零交付，只停錯版候選，保留失敗現場後重開重疊採集。
    journal = parent/'.rotation.json'
    job = read_deployment(journal)
    if not previous or hours<=0 or not job.get('launched') or (parent/'.active-run.json').exists():
        raise ValueError('retry requires --from and an unfinished first deployment')
    old,new = Path(previous).resolve(),Path(job['new'])
    release = read_deployment(new/'release.json')
    merged = parent/'merged'
    backup = parent/('.failed-'+new.name)
    if (str(old)!=job['old'] or new.parent!=parent or old==new or backup.exists() or job['code']==code_version()
            or release.get('merged')!=str(merged) or release.get('project')!=job['project']
            or any(job['families'][ex]['phase']!='overlap' for ex in FAMILIES)):
        raise ValueError('expected a changed checkout and an untouched first handover')
    current = engine.register(old,FAMILIES)
    if any(not v['running'] or v['id']!=job['families'][ex]['roles'][slot]['id']
           for ex,roles in current.items() for slot,v in roles.items()):
        raise ValueError('old containers changed or stopped')
    candidates = engine.register(new,FAMILIES)
    targets = [v for roles in candidates.values() for v in roles.values()]
    if {v['id'] for v in targets} & {v['id'] for roles in current.values() for v in roles.values()}:
        raise ValueError('candidate includes an old container')
    if any(v['image']!=job['image'] or v['user']!=f'{os.getuid()}:{os.getgid()}'
           or v['project']!=(release['merger_project'] if slot=='merge' else job['project'])
           for roles in candidates.values() for slot,v in roles.items()):
        raise ValueError('candidate image, user or project changed')
    verify_empty(old,new,merged,job)
    engine.stop(targets)
    verify_empty(old,new,merged,job)
    backup.mkdir()
    for roles in candidates.values():
        engine.remove_stopped(roles)
    for project in (job['project'],release['merger_project']):
        engine.remove_network(project)
    for path in (new,merged,journal):
        path.rename(backup/path.name)
    fresh = begin(old,parent,True,hours)
    launch(fresh,journal)
    return dict(status='overlap',new=os.path.relpath(fresh['new']),backup=os.path.relpath(backup),project=fresh['project'])


def rotate(previous=None, hours=24, retry=False):
    # 保留原有 Python 入口，與命令列共用選版及啟動鎖。
    from .controller import rotate as run
    return run(previous, hours, retry, parent=COLLECTOR_ROOT/'output/raw')
