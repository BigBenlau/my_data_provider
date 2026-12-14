"""按 Compose 身分、實際掛載和入口核對兩批容器，僅操作已登記的席位。"""
import json
from pathlib import Path
from datetime import datetime, timezone
import subprocess

from .container_logs import ENTRY, docker, option
from ..runtime.state import read_deployment


def containers(project=''):
    # 只查 Compose 容器，透過 ID 及實際掛載區分同名交易所的不同批次。
    label = 'com.docker.compose.project' + (f'={project}' if project else '')
    ids = docker('ps','-aq','--no-trunc','--filter',f'label={label}').split()
    return json.loads(docker('inspect','--type','container',*ids)) if ids else []


def seats(root, family, inventory, project=None):
    # 每個角色必須唯一；拒絕未知入口、外掛冷盤及相同掛載上另一個專案。
    roles = {}
    for c in inventory:
        mounts = [m for m in c['Mounts'] if m['Destination']=='/data']
        if len(mounts)!=1 or mounts[0]['Type']!='bind' or Path(mounts[0]['Source']).resolve()!=(root/family).resolve():
            continue
        labels = c['Config']['Labels']
        owner = labels['com.docker.compose.project']
        service = labels['com.docker.compose.service']
        args = c['Args']
        role = {f'{family}-a':'A',f'{family}-b':'B',family:'merge'}.get(service)
        if (role is None or role in roles or project and project != owner or ENTRY not in args
                or any(m['Destination']=='/cold' for m in c['Mounts'])):
            raise ValueError(f'{root/family}: unexpected container {c["Id"]}')
        cmd = args[args.index(ENTRY)+1:]
        if role=='merge':
            valid = cmd[:1]==['merge-once'] and '--follow' in cmd and option(cmd,'--input')=='/data'
        else:
            valid = (cmd[:1]==['capture'] and option(cmd,'--slot')==role and option(cmd,'--exchange')==family
                     and option(cmd,'--output')=='/data')
        if not valid:
            raise ValueError(f'{service}: command does not match capture role')
        started = c['State'].get('StartedAt')
        # Docker 回傳 UTC 奈秒；主機以微秒核對重啟後的首份歸檔報告。
        epoch = datetime.fromisoformat(started.rstrip('Z')[:26]).replace(tzinfo=timezone.utc).timestamp() if started and not started.startswith('0001-') else 0
        roles[role] = dict(id=c['Id'],image=c['Image'],user=c['Config']['User'],project=owner,started_at=epoch,
                           running=c['State']['Running'],health=c['State'].get('Health',{}).get('Status'))
    return roles


def running_roles(root, family, inventory, project=None):
    # 跨批共用的合併器另按固定專案與掛載路徑辨識。
    roles = seats(root,family,inventory,project)
    release = read_deployment(root/'release.json')
    if release.get('merged'):
        owner = release.get('merger_projects',{}).get(family,release['merger_project'])
        physical = (root/family).resolve().parents[1] if (root/family).is_symlink() else Path(release['merged'])/family
        other = seats(physical.parent,family,inventory,owner)
        if other.keys()-{'merge'} or 'merge' in roles:
            raise ValueError(f'{family}: unexpected collector layout')
        roles.update(other)
    return roles


def register(root, families):
    # 記下不可變的舊映像與完整容器 ID，重試不會改用名稱相近的其他服務。
    inventory = containers()
    saved = {}
    for family in families:
        roles = running_roles(root,family,inventory)
        if roles.keys()!={'A','B','merge'} or len({v['image'] for v in roles.values()})!=1:
            raise ValueError(f'{root/family}: expected both workers and their original merger')
        saved[family] = roles
    if len({roles[s]['project'] for roles in saved.values() for s in ('A','B')})!=1:
        raise ValueError('old batch has inconsistent Compose project labels')
    return saved


def stop(roles):
    # 等待正常結束與 worker 封尾，避免逾時強殺留下尚未交付的資料。
    ids = set(docker('ps','-q','--no-trunc').split())
    running = [r['id'] for r in roles if r['id'] in ids]
    if running:
        docker('stop','--time','-1',*running)


def offline(root, image, user, *cmd):
    # 使用原席位的檔案擁有者，只掛該交易所；結案及校驗均可離線執行。
    identity = ['--user',user] if user else []
    subprocess.run(['docker','run','--rm','--network','none',*identity,'--mount',
                    f'type=bind,src={root},dst=/data','--entrypoint','python',image,ENTRY,
                    *cmd,'--input','/data'],check=True)


def remove_stopped(roles):
    # 重試時略過已移除的舊 ID；一般 docker rm 會拒絕移除任何仍在執行的容器。
    ids = set(docker('ps','-aq','--no-trunc').split())
    targets = [v['id'] for v in roles.values() if v['id'] in ids]
    if targets:
        docker('rm',*targets)


def remove_network(project):
    # 僅回收舊專案且已無端點的預設網路。
    ids = docker('network','ls','-q','--filter',f'label=com.docker.compose.project={project}',
                 '--filter','label=com.docker.compose.network=default').split()
    for item in json.loads(docker('network','inspect',*ids)) if ids else []:
        if not item.get('Containers'):
            docker('network','rm',item['Id'])
