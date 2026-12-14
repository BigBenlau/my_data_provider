"""在主機準備固定配置並啟動 Compose，採集容器自行長期運行。"""
import fcntl
import json
import os
from pathlib import Path
import subprocess
from common.protocol import ADAPTERS, FAMILIES
from ..runtime.redundancy import COLLECTOR_ROOT, code_version, feed_groups, fingerprint, group_config, load_settings, source_inventory
from ..runtime.state import new_run_id, publish, publish_deployment, read, read_deployment
from ..storage.segments.cohorts import attach, schedule_path


def prepare(args):
    # 先展開所有選中市場，防止有錯的設定啟動一半的交易所。
    settings = load_settings(args.config, args.markets, args.symbols)
    families = {ADAPTERS[m] for m in settings['markets']}
    plans = {}
    for family in FAMILIES:
        if family in families:
            config = group_config(family, settings=settings)
            plans[family] = dict(markets=config['market_settings'], sources=len(source_inventory(config)),
                                 websocket_groups=len(feed_groups(config)))
    return settings, plans


def batch_directory(pointer, output, settings, *, image_code=None, controller=None):
    # 一次選定新目錄，重複啟動或 Compose 局部失敗後重試都接續同一批次。
    if output:
        root = output.resolve()
    else:
        active = read_deployment(pointer)
        root = Path(active['path']) if active else pointer.parent / new_run_id()
        if active and not (root/'release.json').is_file():
            raise ValueError(f'{root}: active batch is missing; restore it or select a new --output')
    root.mkdir(parents=True, exist_ok=True)
    stored = read_deployment(root/'release.json')
    project = stored.get('project') or 'step2-' + fingerprint(new_run_id())[:16]
    release = dict(project=project, code=image_code or code_version(), settings=fingerprint(settings))
    if controller is not None:
        release['controller'] = controller
    if stored and any(stored.get(k) != v for k,v in release.items()):
        raise ValueError(f'{root}: release or settings changed; use rotate --from for a full deployment')
    if not stored and any(root.iterdir()):
        raise ValueError(f'{root}: select an empty directory for a new batch')
    if not stored:
        publish_deployment(root/'release.json', release)
    snapshot = root/'settings.json'
    if snapshot.exists() and json.loads(snapshot.read_bytes()) != settings:
        raise ValueError(f'{snapshot}: batch settings were changed')
    if not snapshot.exists():
        publish(snapshot, settings)
    return root, project


def layout(root, families, settings, *, previous=None, filtered=False, image_code=None):
    # 合併器使用固定專案及實體目錄，日常輪換只替換兩個收集席位。
    release = read_deployment(root/'release.json')
    base = root/'merged' if filtered else root.parent/'merged'
    merged = Path(release.get('merged',base))
    for family in families:
        target = (merged/family).resolve()
        attach(root/family,target,group_config(family,settings=settings),image_code=image_code,
               previous=read(previous/family/'manifest.json') if previous else {})
        if previous and not read(previous/family/'manifest.json').get('archive_id'):
            from ..storage.segments.predecessor import register
            register(target,previous/family)
    prior = read_deployment(previous/'release.json') if previous else {}
    merger = release.get('merger_project') or prior.get('merger_project')
    if not merger:
        archive_id = read(merged/min(families)/'manifest.json')['run_id']
        merger = 'step2-merge-' + fingerprint(archive_id)[:16]
    projects = release.get('merger_projects',prior.get('merger_projects',{}))
    publish_deployment(root/'release.json',dict(release,merged=str(merged),merger_project=merger,merger_projects=projects))


def bind_source(path):
    # Compose 以 YAML 所在目錄解析主機掛載，前綴可避免被解讀成具名磁碟區。
    return './' + os.path.relpath(path,COLLECTOR_ROOT/'deploy')


def compose_command(project):
    # 主機的 Compose 設定與掛載來源都以相對路徑表示。
    return ['docker','compose','-f',os.path.relpath(COLLECTOR_ROOT/'deploy/compose.yaml'),'-p',project]


def build_image(root, project):
    # 以唯一新專案建置一次，重試時直接使用已建置的不可變 image ID。
    from ..ops import batch_docker as engine
    env = dict(os.environ,DATA_ROOT=bind_source(root),COLLECTOR_USER=f'{os.getuid()}:{os.getgid()}')
    env.pop('COLLECTOR_IMAGE',None)
    name = project+'-collector'
    def image_id():
        # 只接受本專案的精確映像名稱。
        return engine.docker('image','inspect','--format','{{.Id}}',name).strip()
    try:
        return image_id()
    except RuntimeError:
        subprocess.run([*compose_command(project),'build','collector'],env=env,check=True)
        return image_id()


def compose_up(root, project, families, image=None, *, replace=False):
    # 同版輪換沿用目前在跑的映像 ID，只有新版本才需建置。
    command = compose_command(project)
    env = dict(os.environ, DATA_ROOT=bind_source(root), COLLECTOR_USER=f'{os.getuid()}:{os.getgid()}')
    release = read_deployment(root/'release.json')
    merged = Path(release['merged'])
    env.update(MERGED_ROOT=bind_source(merged),RAW_ROOT=bind_source(merged.parent))
    writers = {}
    for family in families:
        physical = (root/family).resolve().parents[1]
        owner = release.get('merger_projects',{}).get(family,release['merger_project'])
        writers.setdefault((owner,physical.parent),[]).append(family)
        env['QUOTA_'+family.upper()] = bind_source(schedule_path(physical).parent)
    env.pop('COLLECTOR_IMAGE',None)
    if image:
        env['COLLECTOR_IMAGE'] = image
    else:
        built = subprocess.run([*command,'build','collector'], env=env)
        if built.returncode:
            return built.returncode
    env = dict(env,COLLECTOR_IMAGE=image or project+'-collector')
    up = ['up','-d','--no-build','--no-recreate']
    workers = [f'{ex}-{slot}' for ex in families for slot in ('a','b')]
    result = subprocess.run([*command,*up,*workers],env=env)
    if result.returncode:
        return result.returncode
    merger_up = up if image and not replace else up[:-1]
    for (owner,base),names in writers.items():
        env = dict(env,MERGED_ROOT=bind_source(base),RAW_ROOT=bind_source(base.parent))
        result = subprocess.run([*command[:-1],owner,*merger_up,*names],env=env)
        if result.returncode:
            return result.returncode
    return 0


def restore_writer(root, family, prior):
    # 只重建原專案的合併器。掛載根目錄按實體路徑解析，保留 Binance 獨立歸檔。
    release = read_deployment(root/'release.json')
    owner = release.get('merger_projects',{}).get(family,release['merger_project'])
    if owner!=prior['project'] or not prior['image']:
        raise ValueError('unexpected previous merger identity')
    physical = (root/family).resolve().parents[1]
    env = dict(os.environ,DATA_ROOT=bind_source(root),MERGED_ROOT=bind_source(physical.parent),
               RAW_ROOT=bind_source(physical.parent.parent),COLLECTOR_IMAGE=prior['image'],
               COLLECTOR_USER=f'{os.getuid()}:{os.getgid()}')
    env['QUOTA_'+family.upper()] = bind_source(schedule_path(physical).parent)
    subprocess.run([*compose_command(owner),'up','-d','--no-build','--no-deps',family],env=env,check=True)


def start_stack(settings, plans, output, *, filtered=False):
    # 鎖只保護啟動時的批次選擇與 Compose 操作，容器執行期間不需要啟動器。
    parent = COLLECTOR_ROOT/'output/raw'
    pointer = parent / (f'.active-{fingerprint(settings)[:16]}.json' if filtered else '.active-run.json')
    parent.mkdir(parents=True, exist_ok=True)
    with (parent/'.launch.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        handover = read_deployment(parent/'.rotation.json')
        target = str(output.resolve()) if output else read_deployment(pointer).get('path')
        if handover and (not filtered or target in (handover['old'],handover['new'])):
            raise ValueError('batch handover in progress; run rotate to continue')
        root, project = batch_directory(pointer, output, settings)
        for family in plans:
            manifest = read(root/family/'manifest.json')
            if manifest and manifest.get('status') != 'running':
                raise ValueError(f'{root/family}: capture finalized; use start --output with a new directory')
        layout(root,plans,settings,filtered=filtered)
        publish_deployment(pointer, dict(path=str(root)))
        print(f'Batch {os.path.relpath(root)}\nCompose project {project}', flush=True)
        return compose_up(root,project,plans,read_deployment(root/'release.json').get('image'))
