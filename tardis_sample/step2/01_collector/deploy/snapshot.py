"""把一輪交接所需的主機程式和 Docker 建置來源保存在採集目錄之外。"""
import hashlib
import io
import json
import os
from pathlib import Path
import re
import subprocess
import tarfile
import tempfile

from ..storage.archive.retention import sync_directory

SOURCE = Path(__file__).resolve().parents[3]
PACKAGES = ('step2/common', 'step2/01_collector', 'step2/02_normalize_tardis', 'step2/03_compare')
REQUIRED = ('.dockerignore', 'step2/01_collector/settings.json', 'step2/01_collector/01_collect.py',
            'step2/01_collector/deploy/compose.yaml', 'step2/01_collector/deploy/Dockerfile',
            'step2/01_collector/deploy/rotate.py', 'step2/common/__init__.py')
# 只有尚未保存部署程式的舊交接需要 Git。版本來自已核對的發行清單，不解讀日誌中的 Git 參數。
COMPATIBLE_UPGRADE = 'cc6596b982c738f120f53cd0bb73330942e4a0af554905f562dbf694388d6006'
LEGACY = {
    COMPATIBLE_UPGRADE: 'ca487b9512d267fa72ee776e3c83ccbe20928b6e',
    'ced26fe39894f9cd3591514617803063df7eae01957d25874df5e49128a00863': '8e7bdfb99655c0677b152282bd89292db39e46ab',
    'a126a10cfe7027c5f566a76733ca668a5d7b686ec1d5963e8e018098e16043c0': '59a143c49f0a5213455417692f526afde6ce2a0a',
}


def included(path):
    # 白名單只涵蓋程式、建置設定和交易所規格。測試、日誌、環境檔及採集輸出都不隨版保存。
    if path.is_absolute() or '..' in path.parts or 'output' in path.parts or 'tests' in path.parts:
        return False
    if path.as_posix() in REQUIRED:
        return True
    if path.parent == Path('exchange_info'):
        return path.suffix == '.json'
    if path.parent == Path('step2/02_normalize_tardis/reference'):
        return path.suffix == '.ts' or path.name in ('README.md', 'LICENSE')
    return path.suffix == '.py' and any(path.is_relative_to(root) for root in PACKAGES)


def local_files():
    # 在進入目錄前排除輸出，避免掃描歸檔、遞迴複製或收進舊的位元碼。
    yield Path('.dockerignore'), (SOURCE/'.dockerignore').read_bytes()
    for root in (*PACKAGES, 'exchange_info'):
        for folder, dirs, names in os.walk(SOURCE/root, onerror=raise_error):
            dirs[:] = [d for d in dirs if d not in ('output', 'tests', '__pycache__') and not d.startswith('.')]
            for name in names:
                path = Path(folder)/name
                key = path.relative_to(SOURCE)
                if included(key):
                    if path.is_symlink() or not path.is_file():
                        raise ValueError(f'expected a regular deployment source: {path}')
                    yield key, path.read_bytes()


def raise_error(error):
    # 無法完整列舉的目錄不可當成可驗證的版本。
    raise error


def legacy_files(commit):
    # 只讀本機 Git 物件。只取白名單中的普通檔案，絕不展開任意路徑或執行 checkout。
    command = ['git', '-C', str(SOURCE), '--no-replace-objects', 'archive', commit, '--',
               '.dockerignore', 'exchange_info', *PACKAGES]
    try:
        data = subprocess.check_output(command)
        with tarfile.open(fileobj=io.BytesIO(data)) as archive:
            for entry in archive:
                if entry.isfile() and included(Path(entry.name)):
                    yield Path(entry.name), archive.extractfile(entry).read()
    except (subprocess.CalledProcessError, tarfile.TarError, FileNotFoundError) as exc:
        raise ValueError(f'cannot restore rotation source {commit} from local Git; restore the original release') from exc


def fingerprint(hashes):
    # 固定第一版清單的編碼規則。日後新增建置檔案時仍可驗證舊版的完整內容。
    return hashlib.sha256(json.dumps(hashes, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def digest(root):
    # 逐檔核驗完整目錄，新增檔案、符號連結、快取位元碼和缺檔也會使驗證失敗。
    hashes = {}
    for folder, dirs, names in os.walk(root, onerror=raise_error):
        if any((Path(folder)/d).is_symlink() for d in dirs):
            raise ValueError(f'unexpected link in rotation snapshot: {folder}')
        for name in names:
            path = Path(folder)/name
            key = path.relative_to(root)
            if path.is_symlink() or not path.is_file():
                raise ValueError(f'unexpected rotation file: {path}')
            hashes[key.as_posix()] = hashlib.sha256(path.read_bytes()).hexdigest()
    return fingerprint(hashes)


def store(parent):
    # 部署程式屬於主機帳號，放在 raw 旁邊，避免出現在任何容器的行情掛載中。
    return parent.parent/'.rotate-versions'


def trusted(directory):
    # 私有目錄禁止其他帳號寫入，也不能透過連結將執行位置改指別處。
    if (directory.is_symlink() or not directory.is_dir() or directory.stat().st_uid != os.getuid()
            or directory.stat().st_mode & 0o022):
        raise ValueError(f'missing or unsafe rotation directory: {directory}; restore the saved version')


def verified(parent, ref):
    # 日誌只能選擇既有摘要，不能指定可執行檔或路徑。
    if (not isinstance(ref, dict) or ref.get('schema') != 1
            or not all(isinstance(ref.get(k), str) and re.fullmatch('[0-9a-f]{64}', ref[k]) for k in ('sha256','code'))):
        raise ValueError('invalid rotation controller reference')
    base = store(parent)
    trusted(base)
    root = base/ref['sha256']
    trusted(root)
    trusted(root/'app')
    if digest(root/'app') != ref['sha256']:
        raise ValueError(f'rotation snapshot checksum mismatch: {root}; restore the saved version')
    return root/'app'/'step2'


def collect(code, commit):
    # 將檔案固定在記憶體再核對，阻止複製途中更新或主機與映像使用不同交易所規格。
    from ..runtime.redundancy import code_hashes, fingerprint as capture_digest
    files = dict(legacy_files(commit) if commit else local_files())
    if commit:
        # 舊版部署還沒有隔離入口。把相容入口存於採集指紋範圍外，之後不再依賴主機版本或 Git。
        files[Path('rotation_entry.py')] = Path(__file__).with_name('controller.py').read_bytes()
    hashes = {key.as_posix():hashlib.sha256(data).hexdigest() for key, data in files.items()}
    if missing := set(REQUIRED) - hashes.keys():
        raise ValueError(f'incomplete rotation snapshot: {sorted(missing)}')
    if not commit:
        expected = code_hashes()
        actual = {k:hashes.get(k if k=='.dockerignore' or k.startswith('exchange_info/') else 'step2/'+k) for k in expected}
        if capture_digest(expected) != code or actual != expected:
            raise ValueError('rotation source changed while saving; check checkout and exchange_info')
    return files, dict(schema=1, code=code, sha256=fingerprint(hashes))


def save(parent, code, *, legacy=False):
    # 先完整同步來源並原子發布，再允許交接日誌指向此版本。同內容跨日共用一份。
    from ..runtime.redundancy import code_version
    commit = LEGACY.get(code) if legacy else None
    if not commit and code != code_version():
        raise ValueError(f'no matching deployment source for {code}; restore the original checkout for this rotation')
    files, ref = collect(code, commit)
    base = store(parent)
    base.mkdir(mode=0o700, exist_ok=True)
    trusted(base)
    dest = base/ref['sha256']
    if dest.exists():
        verified(parent, ref)
        return ref
    sync_directory(base.parent)
    with tempfile.TemporaryDirectory(dir=base, prefix='.pending-') as staging:
        root = Path(staging)/'tree'
        root.mkdir(mode=0o700)
        (root/'app').mkdir(mode=0o700)
        for key, data in files.items():
            path = root/'app'/key
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open('xb') as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
        for folder, _, _ in os.walk(root, topdown=False, onerror=raise_error):
            sync_directory(Path(folder))
        if digest(root/'app') != ref['sha256']:
            raise ValueError('rotation snapshot failed readback')
        root.rename(dest)
        sync_directory(base)
    return ref


def prune(parent, job):
    # 只回收本控制器產生、完整驗證的舊程式快照。保留現行、前一版及任何未結案工作。
    import shutil
    from ..runtime.state import read
    from common import LOG
    base = store(parent)
    if not base.is_dir() or (parent/'.rotation.json').exists():
        return
    trusted(base)
    keep = {read(Path(job[k])/'release.json').get('controller',{}).get('sha256')
            for k in ('old','new','target') if job.get(k)}
    recent = sorted((p for p in base.iterdir() if re.fullmatch('[0-9a-f]{64}',p.name) and not p.is_symlink()),
                    key=lambda p:p.stat().st_mtime,reverse=True)
    for path in recent[3:]:
        if path.name in keep:
            continue
        try:
            trusted(path)
            app = path/'app'
            trusted(app)
            if (list(path.iterdir())==[app] and all((app/f).is_file() for f in REQUIRED)
                    and digest(app)==path.name):
                shutil.rmtree(path)
        except (OSError,ValueError) as exc:
            LOG.warning('event=deployment_snapshot_retained path=%s error=%s',path,exc)
