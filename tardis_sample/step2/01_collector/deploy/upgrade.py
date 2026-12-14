"""從已有資料的首次交接接續升級。每次只推進一家，所有停止目標使用登記的完整 ID。"""
from contextlib import closing
import ctypes
import fcntl
import os
from pathlib import Path
import sys
import time

from common.protocol import FAMILIES
from common.segments import validate_worker_mark
from ..ops import batch_docker as engine
from ..runtime.network.rest_schedule import Schedule
from ..runtime.network.handshake import legacy_window
from ..runtime.redundancy import code_hashes, code_version, fingerprint, group_config, identity, load_settings, source_inventory
from ..runtime.state import exclusive, new_run_id, publish, publish_deployment, read, read_deployment
from ..storage.archive.reclaim import connect
from ..storage.archive.retention import sync_directory
from ..storage.segments.cohorts import archive_root, attach, schedule_path
from ..storage.segments.merge import marker
from .launch import batch_directory, build_image, compose_up, layout
from .rotate import ERRORS, advance, finalize_previous, readiness


def validate_roles(root, ex, expected, inventory):
    # 以實體掛載、專案、入口和完整 ID 排除名稱相似的無關容器。
    actual = engine.seats(root,ex,inventory,expected['A']['project'])
    if set(actual)!=set(expected) or any(actual[k]['id']!=v['id'] or actual[k]['image']!=v['image']
                                         for k,v in expected.items()):
        raise ValueError(f'{ex}: original containers changed')
    return actual


def preflight(parent, job):
    # 此檢查不建立目錄、鎖或 SQLite。只能接手正在進行的單一首次部署。
    if not job.get('launched') or set(job.get('families',{}))!=set(FAMILIES) or job.get('stagger'):
        raise ValueError('expected an existing five-exchange bootstrap overlap')
    old,new = Path(job['old']),Path(job['new'])
    release = read_deployment(new/'release.json')
    if (old.parent!=parent or new.parent!=parent or old==new or release.get('project')!=job['project'] or
            release.get('image')!=job['image'] or release.get('merged')!=str(parent/'merged') or
            read_deployment(parent/'.active-run.json').get('path') not in (None,str(old),str(new))):
        raise ValueError('unexpected bootstrap roots, image or active run')
    settings = load_settings()
    inventory = engine.containers()
    captures = {}
    for ex in FAMILIES:
        prior = job['families'][ex]
        middle = read(new/ex/'manifest.json')
        archive = archive_root(new/ex)
        m = read(archive/'manifest.json')
        if (archive!=parent/'merged'/ex or not m.get('continuous') or middle.get('archive_id')!=m['run_id']
                or middle.get('identity')!=prior['expected'] or middle.get('status')!='running'
                or m.get('predecessor',{}).get('run_id')!=prior['old_id']
                or read(old/ex/'manifest.json').get('run_id')!=prior['old_id']):
            raise ValueError(f'{ex}: bootstrap identity changed')
        if ex=='binance' and prior['phase']!='overlap':
            raise ValueError('fresh Binance requires both registered generations still in overlap')
        if prior['phase']=='overlap':
            validate_roles(old,ex,prior['roles'],inventory)
        roles = engine.running_roles(new,ex,inventory,job['project'])
        validate_middle(new,ex,roles,job,inventory)
        cfg = group_config(ex,settings=settings)
        if set(source_inventory(middle['config']))-source_inventory(cfg).keys():
            raise ValueError(f'{ex}: upgrade would drop a source')
        captures[ex] = dict(old_id=middle['run_id'],roles=roles,expected=identity(cfg),phase='queued',
                            previous_archive=m['run_id'],overlap_seconds=600)
    return dict(code=code_version(),families=captures,settings=settings,owner=f'{os.getuid()}:{os.getgid()}')


def validate_middle(root, ex, roles, job, inventory):
    # 新舊席位共用原來的可寫排程目錄，不能掛到另一份空排程。
    user = f'{os.getuid()}:{os.getgid()}'
    if set(roles)!={'A','B','merge'} or any(r['image']!=job['image'] or r['user']!=user or not r['running']
                                            for r in roles.values()):
        raise ValueError(f'{ex}: unexpected intermediate deployment')
    quota = schedule_path(root/ex)
    if not quota.is_file() or not os.access(quota,os.W_OK) or not os.access(quota.parent,os.W_OK):
        raise ValueError(f'{ex}: shared quota is missing or not writable')
    check_quota(roles,inventory,quota.parent)


def check_quota(roles, inventory, expected):
    # 連線配額與 REST 租約不得因 Compose 路徑或環境差異而分裂。
    for role in roles.values():
        item = next(c for c in inventory if c['Id']==role['id'])
        paths = [Path(m['Source']).resolve() for m in item['Mounts']
                 if m['Destination']=='/quota' and m.get('RW') and m['Type']=='bind']
        if paths!=[expected.resolve()]:
            raise ValueError('wrong or read-only shared quota mount')


# 已發布的 feb37f9 及 c49c441 交接可更新主機控制程式。新建批次仍使用完整程式指紋。
PINNED_CAPTURE = '9fcb4793da39c9a5ea18650bdb0c98b391470adbd2fefac09bc836206bfeadc1'
PINNED_HANDOVER = '746d87675b990ca535b1bd7a3799d7f1eb176d3f6a6efdfe177f6b1b08635b81'
COMPATIBLE_RUNTIME = '5cc8ad01fdd90abae145a85f0707598f8a08d09e830f7ea19a5a0681ac29876d'


def verify_release(target, up):
    # 主機的交接條件可獨立更新。沿用舊映像必須逐一核對已發布版本、映像及五家預期身分。
    hashes = code_hashes()
    if up['code']==fingerprint(hashes):
        return
    runtime = {k:v for k,v in hashes.items() if not (k.startswith('01_collector/deploy/') and k.endswith('.py'))}
    release = read_deployment(target/'release.json')
    if (up['code'] not in (PINNED_CAPTURE,PINNED_HANDOVER) or fingerprint(runtime)!=COMPATIBLE_RUNTIME
            or not up.get('image') or up['image']!=release.get('image') or release.get('code')!=up['code']
            or set(up['families'])!=set(FAMILIES)
            or any(r['expected']['code_hash']!=up['code'] for r in up['families'].values())):
        raise ValueError('restore the checkout recorded in .rotation.json before resuming')


def provision(parent, job, up):
    # 在建立任何候選之前把實體目錄、映像與舊席位身分寫進原交接紀錄。
    target = Path(job['target'])
    verify_release(target,up)
    root,project = batch_directory(parent/'.active-run.json',target,up['settings'],image_code=up['code'],controller=up.get('controller'))
    if not up.get('image'):
        up.update(project=project,image=build_image(root,project))
        publish_deployment(parent/'.rotation.json',job)
    if project!=up['project']:
        raise ValueError('upgrade checkout or target project changed')
    prior = read_deployment(Path(job['new'])/'release.json')
    release = read_deployment(root/'release.json')
    projects = dict(prior.get('merger_projects',{}),binance='step2-merge-'+project.removeprefix('step2-'))
    publish_deployment(root/'release.json',dict(release,image=up['image'],previous=job['new'],
                       merged=str(parent/'merged'),merger_project=prior['merger_project'],merger_projects=projects))


def fresh_layout(parent, target, cfg, quota, *, image_code=None):
    # 新實體目錄與舊 merged 同層，獨立正式序號，唯一共享的資料是出口排程。
    dst = parent/('fresh-'+target.name)/'binance'
    attach(target/'binance',dst,cfg,image_code=image_code)
    manifest = read(dst/'manifest.json')
    if manifest.get('predecessor') or not manifest['continuous']:
        raise ValueError('fresh archive cannot have a predecessor')
    if not manifest.get('fresh_archive'):
        publish(dst/'manifest.json',dict(manifest,fresh_archive=True,opened_us=manifest['started_us']))
    publish(dst/'_state/quota.json',dict(path=quota.parent.relative_to(parent).as_posix()))
    with closing(Schedule(quota,cfg)) as schedule:
        schedule.prepare_fresh(manifest['run_id'])
    return dst


def verified_rest(root, archive, seq):
    # 以新側真實輸入游標、正式序號、請求身分與深度邊核對八份快照及四份 OI。
    manifest = read(root/'manifest.json')
    cfg = manifest['config']
    expected = {name for name,f in source_inventory(cfg).items() if f['channel'] in ('depthSnapshot','openInterest')}
    lanes = [manifest.get('cohort_id',manifest['run_id'])+'/'+s for s in ('A','B')]
    with connect(schedule_path(root)) as db:
        ok = dict(db.execute('SELECT id,request_id FROM startup WHERE archive=? AND success IS NOT NULL',
                             (manifest['archive_id'],)))
    with connect(archive/'_state/merge.sqlite') as db:
        verified = {name for name, in db.execute('SELECT DISTINCT n.name FROM source_counts s '
                    'JOIN verified_inputs v USING(worker) JOIN feed_names n ON n.id=s.feed '
                    'WHERE worker IN (?,?) AND s.first_input<=v.last AND s.first_seq<=?',(*lanes,seq))}
        pending = db.execute('SELECT feed,request_id FROM snapshot_links WHERE snapshot_seq<=? AND matched_seq IS NULL',
                             (seq,)).fetchall()
        links = {name for name,request in db.execute('SELECT feed,request_id FROM snapshot_links '
                 'WHERE snapshot_seq<=? AND matched_seq<=?',(seq,seq)) if ok.get(name)==request}
    if pending:
        # 已驗證水位過了回應一分鐘仍無銜接時，只重排該商品的失敗暖機，保留既有原文。
        through = read(archive/'_state/verified.json').get('through_us',0)/1e6
        with connect(schedule_path(root),'rw') as db,db:
            db.executemany('UPDATE startup SET success=NULL,due=? WHERE archive=? AND id=? AND request_id=? '
                           'AND success<=? AND owner IS NULL',
                           [(time.time(),manifest['archive_id'],name,request,through-60) for name,request in pending])
    return sorted(name for name in expected if name not in verified or name.endswith('/depthSnapshot') and name not in links)


def stage(parent, job, ex, record):
    # 先完成能安全退出的第一代。Coinbase 每商品舊席各三份心跳，須先退第一代才可加兩席。
    up = job['upgrade']
    prior = job['families'][ex]
    middle,target = Path(job['new']),Path(job['target'])
    if ex!='binance' and prior['phase']=='overlap':
        prior['overlap_seconds'] = 600
        waiting = advance(job,ex,prior)
        publish_deployment(parent/'.rotation.json',job)
        if waiting and ex=='coinbase':
            return ['Coinbase heartbeat capacity requires first verified handover',*waiting]
    if ex=='coinbase':
        check_coinbase(job,record)
    quota = schedule_path(middle/ex)
    legacy_window(quota,253402300799)
    if ex=='binance':
        archive = fresh_layout(parent,target,group_config(ex,settings=up['settings']),quota,image_code=up['code'])
    else:
        layout(target,[ex],up['settings'],previous=middle,image_code=up['code'])
        archive = archive_root(target/ex)
    rid = read(archive/'manifest.json')['run_id']
    if (rid==record['previous_archive']) != (ex!='binance'):
        raise ValueError(f'{ex}: wrong archive continuity')
    record.update(archive_id=rid,phase='launching')
    publish_deployment(parent/'.rotation.json',job)
    return []


def check_coinbase(job, record):
    # 檢查每個商品重複訂閱的最壞數量，舊版每席在三個頻道都要求 heartbeat。
    inventory = engine.containers()
    counts = {}
    for name,roles in [('old',job['families']['coinbase']['roles']),('new',record['roles'])]:
        batch = Path(job[name])
        cfg = read(batch/'coinbase/manifest.json')['config']['market_settings']['coinbase']
        seats = engine.seats(batch,'coinbase',inventory,roles['A']['project'])
        for slot in ('A','B'):
            if not seats.get(slot,{}).get('running'):
                continue
            for symbol in cfg['symbols']:
                for channel in cfg['channels']:
                    for item in (channel,'heartbeat'):
                        k = symbol,item
                        counts[k] = counts.get(k,0)+1
    if max(counts.values(),default=0)+2>10:
        raise ValueError('Coinbase per-product subscription limit')


def launch_target(parent, job, ex, record):
    # 兩席在一步內啟動，舊的正式合併器只由同一 Compose 專案原位更新一次。
    up,target = job['upgrade'],Path(job['target'])
    inventory = engine.containers()
    roles = engine.running_roles(target,ex,inventory,up['project'])
    writer = roles.get('merge')
    original = record['roles']['merge']
    if writer and writer['image']!=up['image'] and (ex=='binance' or writer['id']!=original['id']):
        raise ValueError(f'{ex}: unexpected archive writer')
    if any(v['image']!=up['image'] for k,v in roles.items() if k!='merge'):
        raise ValueError(f'{ex}: unexpected target worker')
    replace = bool(writer and writer['image']!=up['image'])
    if compose_up(target,up['project'],[ex],up['image'],replace=replace):
        raise RuntimeError(f'{ex}: failed to launch new pair and merger')
    inventory = engine.containers()
    roles = engine.running_roles(target,ex,inventory,up['project'])
    if set(roles)!={'A','B','merge'} or any(r['image']!=up['image'] for r in roles.values()):
        raise ValueError('replacement containers not running the selected release')
    check_quota(roles,inventory,schedule_path(target/ex).parent)
    record.update(phase='overlap',target_roles=roles)
    publish_deployment(parent/'.rotation.json',job)


def swap_paths(a, b):
    # 同一檔案系統以原子交換取代舊目錄，沒有固定入口不存在的時間窗。
    libc = ctypes.CDLL(None,use_errno=True)
    if sys.platform=='darwin':
        result = libc.renamex_np(os.fsencode(a),os.fsencode(b),2)
    elif sys.platform.startswith('linux') and hasattr(libc,'renameat2'):
        result = libc.renameat2(-100,os.fsencode(a),-100,os.fsencode(b),2)
    else:
        raise RuntimeError('atomic directory exchange unavailable')
    if result!=0:
        raise OSError(ctypes.get_errno(),os.strerror(ctypes.get_errno()))
    sync_directory(a.parent)
    sync_directory(b.parent)


def switch_archive(parent, middle, target, record):
    # 已停止的舊歸檔留在同一深度，保留 predecessor 及配額相對引用，重試時辨識已交換狀態。
    fixed = parent/'merged/binance'
    dest = archive_root(target/'binance')
    saved = parent/('preserved-'+target.name)/'binance'
    saved.parent.mkdir(exist_ok=True)
    if read(dest/'manifest.json').get('run_id')!=record['archive_id']:
        raise ValueError('fresh archive changed')
    if not fixed.is_symlink():
        if read(fixed/'manifest.json').get('run_id')!=record['previous_archive']:
            raise ValueError('old archive changed')
        if not saved.is_symlink() and not saved.exists():
            saved.symlink_to(os.path.relpath(dest,fixed.parent),target_is_directory=True)
        if not saved.is_symlink() or saved.resolve()!=dest:
            raise ValueError('unsafe archive exchange destination')
        fd = os.open(fixed,os.O_RDONLY | os.O_DIRECTORY)
        try:
            fcntl.flock(fd,fcntl.LOCK_EX | fcntl.LOCK_NB)
            with exclusive(fixed/'.collector.lock'),exclusive(fixed/'_state/merge.lock'):
                swap_paths(fixed,saved)
        finally:
            os.close(fd)
    if fixed.resolve()!=dest or read(saved/'manifest.json').get('run_id')!=record['previous_archive']:
        raise ValueError('incomplete archive switch')
    source = saved/'inputs'/middle.name
    if read(source/'manifest.json').get('run_id')!=record['old_id']:
        raise ValueError('old cohort changed')
    link = middle/'.preserved-binance'
    if not link.is_symlink():
        link.symlink_to(os.path.relpath(source,middle),target_is_directory=True)
    if link.resolve()!=source or not (middle/'binance').is_symlink():
        raise ValueError('unexpected old Binance link')
    os.replace(link,middle/'binance')
    sync_directory(middle)


def stop_binance(parent, job, record):
    # 不排空、不回收舊 Binance。只在確認兩代的席位已封尾並停止所有舊寫入者後才換入口。
    old,middle = Path(job['old']),Path(job['new'])
    prior = job['families']['binance']
    inventory = engine.containers()
    groups = [(old,prior),(middle,record)]
    for batch,entry in groups:
        roles = validate_roles(batch,'binance',entry['roles'],inventory) if batch==old else engine.running_roles(
            batch,'binance',inventory,job['project'])
        if any(roles.get(k,{}).get('id')!=r['id'] for k,r in entry['roles'].items()):
            raise ValueError('Binance container identity changed')
        if read(batch/'binance/manifest.json').get('run_id')!=entry['old_id']:
            raise ValueError('Binance capture identity changed')
    for batch,entry in groups:
        if batch==middle:
            waiting = confirm_target(Path(job['target']),'binance',job['upgrade'],record)
            if waiting:
                raise ValueError('Binance replacement changed before second stop: '+str(waiting))
        roles = entry['roles']
        engine.stop([roles['A'],roles['B']])
        for slot in ('A','B'):
            mark = read(batch/'binance/workers'/slot/'sealed.json')
            if mark.get('stopped') is not True or mark.get('run_id')!=entry['old_id'] or mark.get('worker')!=slot:
                raise ValueError(f'Binance {slot} has not sealed')
        engine.stop([roles['merge']])
    record.update(phase='switching')
    publish_deployment(parent/'.rotation.json',job)


def confirm_target(target, ex, up, record):
    # 停止任何舊席位前再次核對新容器與收據，重試不能把另一個專案誤判為接手者。
    inventory = engine.containers()
    roles = engine.running_roles(target,ex,inventory,up['project'])
    if any(roles.get(k,{}).get('id')!=r['id'] for k,r in record['target_roles'].items()):
        raise ValueError(f'{ex}: replacement identity changed')
    check_quota(roles,inventory,schedule_path(target/ex).parent)
    issues = readiness(target,ex,up,record)
    if issues:
        return issues
    archive = archive_root(target/ex)
    report = read(archive/'_state/archive-health.json')
    if read(archive/'manifest.json')['run_id']!=record['archive_id']:
        raise ValueError(f'{ex}: archive identity changed')
    seq = report['verified_through_seq']
    if ex=='binance':
        missing = verified_rest(target/ex,archive,seq)
        if missing:
            return ['awaiting verified fresh REST and depth links: '+','.join(missing)]
    record['receipt'] = dict(seq=seq,inputs=report.get('verified_inputs',{}),at=time.time())
    return []


def seal_deadline(root, manifest, prior):
    # 封尾檔在最後一個 ready 段之後發布。即使停止後尚未更新交接紀錄就中斷，仍等足五分鐘。
    due = prior.get('after',0)
    for slot in ('A','B'):
        folder = root/'workers'/slot
        mark = marker(folder,slot)
        if not mark or not mark['stopped'] or mark.get('run_id')!=prior['old_id']:
            raise ValueError(f'{root.name}/{slot}: original worker has not sealed')
        validate_worker_mark(manifest,slot,mark,time.time_ns()//1000)
        due = max(due,mark['boundary']+300,(folder/'sealed.json').stat().st_mtime+300)
    return due


def close_legacy(parent, job, ex, record):
    # 已停收的第一代不能等待下游健康。下游需要這一步的最終序號才能解除 legacy 排序限制。
    prior = job['families'][ex]
    if prior['phase'] not in ('overlap','buffer'):
        return
    old = Path(job['old'])
    root = old/ex
    if prior['phase']=='overlap' and not all(read(root/'workers'/s/'sealed.json').get('stopped') is True for s in 'AB'):
        return
    archive = parent/'merged'/ex
    m, dest = read(root/'manifest.json'),read(archive/'manifest.json')
    reference = dest.get('predecessor',{})
    if (old.parent!=parent or root.is_symlink() or m.get('run_id')!=prior['old_id'] or m.get('archive_id')
            or m['config']['family']!=ex or not dest.get('continuous') or dest.get('run_id')!=record['previous_archive']
            or dest['config']['family']!=ex or reference.get('run_id')!=prior['old_id']
            or reference.get('path')!=root.relative_to(parent).as_posix()):
        raise ValueError(f'{ex}: original archive identity changed')
    prior['legacy_archive_id'] = dest['run_id']
    if read(root/'_state/reclaim.json').get('status')=='complete':
        # 舊版本可能已移除容器，尚未更新交接紀錄。正常回收入口會再核對收據。
        return
    roles = validate_roles(old,ex,prior['roles'],engine.containers())
    if any(roles[s]['running'] for s in 'AB'):
        prior['phase'] = 'overlap'
        prior.pop('after',None)
        return
    due = seal_deadline(root,m,prior)
    prior.update(phase='buffer',after=due)
    if time.time()>=due:
        finalize_previous(root,prior)


def step(parent, job, ex, record):
    # 舊合併器與上一代 worker 分別結案。連續市場既有輸入收據保留至完全驗證。
    up,target = job['upgrade'],Path(job['target'])
    if ex!='binance':
        close_legacy(parent,job,ex,record)
    if record['phase']=='queued':
        waiting = stage(parent,job,ex,record)
        if waiting:
            return waiting
    if record['phase']=='launching':
        launch_target(parent,job,ex,record)
        return ['waiting for both workers to seal and overlap for ten minutes']
    if record['phase']=='overlap':
        waiting = confirm_target(target,ex,up,record)
        if waiting:
            return waiting
        publish_deployment(parent/'.rotation.json',job)
        if ex=='binance':
            stop_binance(parent,job,record)
    if record['phase']=='switching':
        if not (parent/'merged/binance').is_symlink():
            waiting = confirm_target(target,ex,up,record)
            if waiting:
                return waiting
        switch_archive(parent,Path(job['new']),target,record)
        for entry in (job['families'][ex],record):
            engine.remove_stopped(entry['roles'])
        record.update(phase='complete')
    elif ex!='binance':
        prior = job['families'][ex]
        if prior['phase']!='complete':
            prior.update(expected=record['expected'],overlap_seconds=600)
            wait = advance(dict(up,old=job['old'],new=job['target']),ex,prior)
            if prior['phase']!='complete':
                return wait or ['draining original archive']
        return advance(dict(up,old=job['new'],new=job['target']),ex,record)
    return []


def finish(parent, job):
    # 所有市場都移交後才更新全域 active，並保留最後的身分與交付收據。
    up = job['upgrade']
    for project in {job['project'],job['families']['binance']['roles']['A']['project']}:
        engine.remove_network(project)
    target = Path(job['target'])
    publish(target/'upgrade-receipts.json',dict(image=up['image'],families=up['families']))
    publish_deployment(parent/'.active-run.json',dict(path=job['target']))
    (parent/'.rotation.json').unlink()
    sync_directory(parent)
    return dict(status='complete',active=os.path.relpath(target),image=up['image'])


def resume(parent, job):
    # 完成一家的交接後才輪到下一家，單次 cron 即使中斷也沿用同一目錄和角色身分。
    up = job['upgrade']
    if up['owner']!=f'{os.getuid()}:{os.getgid()}' or os.getuid()==0:
        raise ValueError('resume using the original non-root deployment account')
    provision(parent,job,up)
    errors = {}
    active = next((ex for ex in FAMILIES if up['families'][ex]['phase']!='complete'),None)
    for ex in FAMILIES:
        record = up['families'][ex]
        # 新部署仍只推進一家。已進入緩衝的舊批可各自封尾，毋須等待其他交易所恢復。
        if ex!=active and (ex=='binance' or record['phase']!='queued' or job['families'][ex]['phase']!='buffer'):
            continue
        try:
            if ex!=active:
                close_legacy(parent,job,ex,record)
                record['waiting'] = []
            elif record['phase']!='quota':
                record['waiting'] = step(parent,job,ex,record)
            if record['phase'] in ('complete','quota'):
                record['phase'] = 'quota'
                publish_deployment(parent/'.rotation.json',job)
                legacy_window(schedule_path(Path(job['target'])/ex),time.time()+300)
                record.update(phase='complete',waiting=[])
        except ERRORS as exc:
            errors[ex] = str(exc)
            record['waiting'] = [str(exc)]
        publish_deployment(parent/'.rotation.json',job)
    if all(r['phase']=='complete' for r in up['families'].values()) and not errors:
        return finish(parent,job)
    return preview(job,errors)


def preview(job, errors=None):
    # 只回報相對路徑、待執行的階段與經核對的映像，不列出完整環境。
    up = job['upgrade']
    exchanges = {}
    for ex,record in up['families'].items():
        state = dict(phase=record['phase'],waiting=record.get('waiting',[]))
        if ex!='binance':
            prior = job['families'][ex]
            state.update(legacy_phase=prior['phase'],legacy_finalized_seq=prior.get('finalized_seq'))
        exchanges[ex] = state
    return dict(status='preview' if errors is None else 'handover',old=os.path.relpath(job['old']),
                current=os.path.relpath(job['new']),target=os.path.relpath(job['target']),fresh_archive='binance',
                image=up.get('image'),code=up['code'],errors=errors or {},exchanges=exchanges)


def upgrade(parent, dry_run):
    # 預覽不建立鎖、批次、配額或容器。正式執行與日常 cron 共用入口鎖。
    if os.getuid()==0:
        raise ValueError('run the upgrade as the non-root collector owner')
    if not dry_run:
        with exclusive(parent/'.launch.lock') as lock:
            return prepare(parent,False,lock=lock)
    return prepare(parent,True)


def prepare(parent, dry_run, *, lock=None):
    # 只有已存在的首輪交接能進入此分支，完成後重跑亦不建立另一份新歸檔。
    path = parent/'.rotation.json'
    job = read_deployment(path)
    if not job:
        active = read_deployment(parent/'.active-run.json').get('path')
        if active and (Path(active)/'upgrade-receipts.json').is_file():
            return dict(status='complete',active=os.path.relpath(active))
    if not job.get('upgrade'):
        job['upgrade'] = preflight(parent,job)
        job['target'] = str(parent/new_run_id())
        if not dry_run:
            from .snapshot import save
            job['upgrade']['controller'] = save(parent, job['upgrade']['code'])
            publish_deployment(path,job)
    if lock is not None and not dry_run:
        from .controller import dispatch
        return dispatch(parent, job, lock)
    return preview(job) if dry_run else resume(parent,job)
