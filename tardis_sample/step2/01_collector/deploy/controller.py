"""主機以同一把啟動鎖選版。每次只在隔離的直譯器中用保存版本推進一次交接。"""
from importlib import import_module
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def rotate(previous=None, hours=24, retry=False, *, parent=None):
    # 續跑時先找已登記的版本，避免在目前 checkout 載入新一代的交接和建置邏輯。
    from ..runtime.state import exclusive, read_deployment
    parent = parent or Path(__file__).resolve().parents[1]/'output/raw'
    parent.mkdir(parents=True, exist_ok=True)
    try:
        with exclusive(parent/'.launch.lock') as lock:
            if retry:
                from .rotate import retry_empty
                return retry_empty(parent, previous, hours)
            job = read_deployment(parent/'.rotation.json')
            if not job:
                from .rotate import select_job
                job = select_job(parent, previous, hours)
                if 'status' in job:
                    return job
            result = dispatch(parent, job, lock, previous, hours)
            if result.get('status')=='complete':
                from .snapshot import prune
                prune(parent, job)
            return result
    except BlockingIOError:
        return dict(status='busy')


def dispatch(parent, job, lock, previous=None, hours=24):
    # 首次重疊升級有獨立目標與程式指紋，不能拿中間批次的版本接手。
    from . import snapshot
    target = job.get('upgrade') or job
    code = target['code']
    if 'controller' in target:
        ref = target['controller']
    else:
        if job.get('upgrade') and code not in snapshot.LEGACY:
            from .upgrade import PINNED_CAPTURE, PINNED_HANDOVER, verify_release
            if code in (PINNED_CAPTURE,PINNED_HANDOVER):
                # 由原相容控制器核對舊 runtime、預期身分和映像，不以本版替代。
                code = snapshot.COMPATIBLE_UPGRADE
            else:
                verify_release(Path(job['target']), target)
        ref = snapshot.save(parent, code, legacy=True)
    source = snapshot.verified(parent, ref)
    script = source/'01_collector/deploy/controller.py'
    if not script.is_file():
        script = source.parent/'rotation_entry.py'
    args = [sys.executable, '-I', '-B', str(script), str(source), str(parent), json.dumps(ref),
            str(previous or ''), str(hours)]
    # 子程序繼承同一個鎖描述符。主程序意外退出時，也不會有第二個 cron 同步操作容器。
    with tempfile.TemporaryFile() as result:
        subprocess.run([*args, str(result.fileno())], pass_fds=(lock.fileno(), result.fileno()),
                       stdout=sys.stderr, check=True)
        result.seek(0)
        return json.load(result)


def run_saved(source, parent, ref, previous, hours):
    # 先以保存版本重新計算採集指紋，再核對已登記的批次。所有資料路徑仍以主機 raw 為準。
    sys.path.insert(0, str(source))
    import_module('common').configure_logging()
    state = import_module('01_collector.runtime.state')
    rotation = import_module('01_collector.deploy.rotate')
    journal = parent/'.rotation.json'
    job = state.read_deployment(journal)
    target = job.get('upgrade') or job
    if (rotation.code_version() != ref['code'] or target.get('controller', ref) != ref
            or Path(rotation.__file__).resolve().parent != source/'01_collector/deploy'):
        raise ValueError('saved rotation controller does not match the registered version')
    if job.get('upgrade'):
        import_module('01_collector.deploy.upgrade').verify_release(Path(job['target']), target)
    elif target.get('code') != ref['code']:
        raise ValueError('rotation code differs from the saved deployment')
    root = Path(job['target'] if job.get('upgrade') else job['new'])
    if root.parent != parent.resolve() or root == Path(job['old']):
        raise ValueError('unexpected rotation target directory')
    path = root/'release.json'
    release = state.read_deployment(path)
    if release and (release.get('code') != target['code'] or release.get('controller', ref) != ref
                    or any(release.get(k) and target.get(k) and release[k] != target[k] for k in ('project','image'))):
        raise ValueError('rotation target release changed')
    if not job.get('upgrade') and previous and job['old'] != str(Path(previous).resolve()):
        raise ValueError('--from differs from the active batch; use rotate without --from to continue')
    if 'controller' not in target:
        target['controller'] = ref
        state.publish_deployment(journal, job)
    if release and 'controller' not in release:
        state.publish_deployment(path, dict(release, controller=ref))
    return rotation.tick(parent, previous or None, hours)


if __name__ == '__main__':
    _, source, parent, ref, previous, hours, descriptor = sys.argv
    try:
        result = run_saved(Path(source), Path(parent), json.loads(ref), previous, int(hours))
        with os.fdopen(int(descriptor), 'w') as stream:
            json.dump(result, stream)
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.CalledProcessError) as exc:
        raise SystemExit(str(exc))
