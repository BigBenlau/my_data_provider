"""在 Docker 主機保存 01 歷代容器日誌，核對退役身分後回收容器。"""
import argparse
from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import zlib


ENTRY = '/app/step2/01_collector/01_collect.py'
RAW = Path(__file__).resolve().parents[1] / 'output/raw'
PROBLEMS = (OSError, ValueError, KeyError, TypeError, AttributeError, RuntimeError, EOFError, zlib.error)
LEVEL = re.compile(rb'\b(WARNING|ERROR|CRITICAL)\b')
EVENT = re.compile(rb'\bevent=([\w.-]{1,100})')
CAUSE = re.compile(rb'no space left on device|disk quota exceeded|read-only (?:file system|database)|'
                   rb'attempt to write a readonly database|database is locked|disk I/O error|'
                   rb'permission denied|out of memory|database or disk is full|free disk below configured reserve|'
                   rb'spool memory byte limit exceeded|spool memory queue full|unacknowledged spool exceeds capacity|'
                   rb'spool drain timeout|durable record exceeds IPC limit', re.I)


def now():
    # 記錄取證時間，一律使用 UTC。
    return datetime.now(timezone.utc).isoformat()


def sync_dir(path):
    # 確保剛發布的報告或日誌檔名已寫入目錄。
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def mkdir(path):
    # 同步新建目錄的父目錄，保證已驗證的檔案在崩潰後仍可尋址。
    if not path.is_dir():
        mkdir(path.parent)
        path.mkdir(mode=0o700, exist_ok=True)
        sync_dir(path.parent)


def write_json(path, data):
    # 只有完整寫入的清單才會取代上一份。
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as temp:
        stage = Path(temp.name)
        try:
            temp.write(json.dumps(data, ensure_ascii=False, indent=2).encode())
            temp.flush()
            os.fsync(temp.fileno())
            os.replace(stage, path)
            sync_dir(path.parent)
        finally:
            stage.unlink(missing_ok=True)


def docker(*args):
    # 完整日誌另外以管線讀取，這裡只擷取小型控制命令的結果。
    result = subprocess.run(['docker', *args], capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or f'docker {args[0]} exited {result.returncode}')
    return result.stdout


def option(args, name):
    # 取得歷代入口實際傳入的席位、交易所或資料根目錄。
    return args[args.index(name) + 1] if name in args[:-1] else ''


def inspect_container(cid):
    # 以真正的 Python 入口辨認容器；只保存診斷需要的欄位。
    info, = json.loads(docker('inspect', '--type', 'container', cid))
    cmd = [info['Path'], *(info['Args'] or [])]
    if info['Id'] != cid or ENTRY not in cmd:
        return None
    before, args = cmd[:cmd.index(ENTRY)], cmd[cmd.index(ENTRY) + 1:]
    if before and (not re.fullmatch(r'python(?:3(?:\.\d+)?)?', Path(before[0]).name)
                   or any(arg != '-u' for arg in before[1:])):
        return None
    labels = info['Config'].get('Labels') or {}
    mounts = {m['Destination']: m for m in info['Mounts']}
    mount = mounts.get('/data', {})
    state = info['State']
    log = info['HostConfig'].get('LogConfig') or {}
    return dict(id=cid, name=info['Name'].lstrip('/'), image=info['Image'], created=info['Created'],
                role=next(iter(args), ''), exchange=option(args, '--exchange') or labels.get('collector.exchange'),
                data_arg=option(args, '--root') or option(args, '--output') or option(args, '--input'),
                worker=option(args, '--worker-id'), worker_label=labels.get('collector.worker'),
                group=labels.get('collector.group'), compose_project=labels.get('com.docker.compose.project'),
                compose_dir=labels.get('com.docker.compose.project.working_dir'), host_output=option(args, '--host-output'),
                mount=mount.get('Source'), mount_type=mount.get('Type'), nested=any(p.startswith('/data/') for p in mounts),
                status=state['Status'], started=state['StartedAt'], finished=state['FinishedAt'],
                exit_code=state['ExitCode'], oom_killed=state['OOMKilled'], error=state.get('Error'),
                restarts=info['RestartCount'], health=state.get('Health') or {}, log_driver=log.get('Type'),
                log_limits={k:v for k,v in (log.get('Config') or {}).items() if k in ('max-file','max-size')})


def within(value, root):
    # 路徑必須是絕對路徑並解析連結，避免同名前綴命中別人的 checkout。
    return bool(value and Path(value).is_absolute() and Path(value).resolve().is_relative_to(root))


def retirement(item, raw):
    # 只在可核對的主機資料掛載內，區分暫停、待補交及真正退役的容器。
    if item['status'] != 'exited':
        return item['status']
    if item['mount_type'] != 'bind' or not within(item['mount'], raw) or item['nested'] or item['data_arg'] != '/data':
        return 'unverified_data_mount'
    root = Path(item['mount'])
    manifest = json.loads((root / 'manifest.json').read_bytes())
    if item['role'] != 'worker':
        if item['role'] in ('cluster', 'capture', 'merge-once', 'supervise', 'run') and manifest.get('status') == 'stopped':
            return 'retired'
        return 'batch_not_finalized_or_one_off'
    worker = item['worker']
    if (not re.fullmatch('[0-9a-f]{12}', worker) or worker != item['worker_label'] or not item['group']
            or item['group'] != manifest['config'].get('config_hash')):
        return 'unverified_worker'
    roles = json.loads((root / '_state/supervisor.json').read_bytes())
    active = roles['active']
    if not isinstance(active, list):
        raise ValueError('invalid supervisor active seats')
    seats = active + [roles[r]['worker'] for r in ('candidate', 'retiring') if roles[r] is not None]
    if any(not isinstance(seat, str) for seat in seats):
        raise ValueError('invalid supervisor worker identity')
    if worker in seats:
        return 'supervisor_seat'
    incident = roles.get('storage_incidents', {}).get(worker, {})
    pending = incident and not (incident.get('recovered_us') or incident.get('resumed_us'))
    if incident.get('isolated') is not True and (pending or (root / '_spool' / worker).exists()):
        return 'pending_worker_recovery'
    return 'retired'


@contextmanager
def log_stream(item):
    # 手動取證時一併讀取 stdout 與 stderr，讀取失敗即中止該次匯出。
    if item['log_driver'] == 'none':
        raise ValueError('Docker logging driver is none')
    with subprocess.Popen(['docker','logs','--timestamps',item['id']], stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT) as child:
        try:
            yield child.stdout
            if child.wait():
                raise RuntimeError(f'docker logs failed for {item["name"]} (exit {child.returncode})')
        finally:
            if child.poll() is None:
                child.kill()


def copy_stream(stream, target, limit=None):
    # 每次最多取 64 KiB，原始位元組全數保存；過長單行的分析只看首段。
    digest = hashlib.sha256()
    events, causes = Counter(), Counter()
    samples = {}
    size = lines = 0
    line_start = True
    first = last = ''
    while limit is None or size < limit:
        part = stream.readline(65536 if limit is None else min(65536, limit - size))
        if not part:
            break
        if limit is None and line_start and part.lower().startswith((b'error response from daemon:', b'error from daemon in stream:')):
            raise OSError(part[:500].decode(errors='replace').strip())
        target.write(part)
        digest.update(part)
        size += len(part)
        if line_start:
            lines += 1
            stamp = re.match(rb'\d{4}-\d\d-\d\dT[\d:.]+Z', part)
            if stamp:
                last = stamp[0].decode()
                first = first or last
            level, event, cause = LEVEL.search(part), EVENT.search(part), CAUSE.search(part)
            if level:
                key = (event[1] if event else level[1]).decode()
                events[key] += 1
            if cause:
                key = cause[0].lower().decode()
                causes[key] += 1
                samples[key] = part[:500].decode(errors='replace').strip()
        line_start = part.endswith(b'\n')
    if limit is not None and size != limit:
        raise OSError('log file truncated during collection')
    return dict(sha256=digest.hexdigest(), bytes=size, lines=lines, first=first, last=last,
                warning_error_events=dict(events.most_common()), cause_mentions=dict(causes), samples=samples)


def archive(directory, source, *, host_file=False):
    # 串流壓縮後逐塊讀回核對，摘要當檔名，活容器輪替前的歷史快照仍可查。
    mkdir(directory)
    with tempfile.NamedTemporaryFile(dir=directory, delete=False) as temp:
        stage = Path(temp.name)
        try:
            with (source.open('rb') if host_file else source) as stream, gzip.GzipFile(
                    filename='', fileobj=temp, mode='wb', mtime=0, compresslevel=3) as target:
                limit = os.fstat(stream.fileno()).st_size if host_file else None
                stats = copy_stream(stream, target, limit)
            temp.flush()
            os.fsync(temp.fileno())
            check = hashlib.sha256()
            with gzip.open(stage, 'rb') as verified:
                for block in iter(lambda: verified.read(1024 * 1024), b''):
                    check.update(block)
            if check.hexdigest() != stats['sha256']:
                raise ValueError('log archive verification failed')
            os.replace(stage, directory / (stats['sha256'] + '.log.gz'))
            sync_dir(directory)
            return stats
        finally:
            stage.unlink(missing_ok=True)


def same_lifecycle(first, second):
    # 容器在兩次核對間曾啟停，留待下一輪確認。
    keys = ('id', 'status', 'started', 'finished', 'restarts')
    return bool(second and all(first[k] == second[k] for k in keys))


def evidence(item, raw):
    # 報告中的主機路徑以原始資料根目錄為基準，Docker 身分核對仍使用實際掛載。
    paths = {k:os.path.relpath(item[k],raw) for k in ('mount','compose_dir','host_output')
             if item.get(k) and Path(item[k]).is_absolute()}
    return dict(item,**paths)


def handle(item, raw, out, mode):
    # 回收前重新核對容器與主管角色。手動 collect 才會匯出日誌。
    row = dict(container=evidence(item,raw))
    try:
        row['decision'] = retirement(item, raw)
    except PROBLEMS as exc:
        row.update(decision='retirement_unverified', reason=str(exc))
    if mode == 'cleanup' and row['decision'] != 'retired':
        return row
    try:
        if mode == 'cleanup':
            latest = inspect_container(item['id'])
            if not same_lifecycle(item, latest) or retirement(latest, raw) != 'retired':
                row['decision'] = 'changed_during_collection'
            else:
                docker('rm', item['id'])
                row['decision'] = 'removed'
        else:
            directory = out / 'containers' / item['id']
            row['log'] = archive(directory, log_stream(item))
            row['captured_at'] = now()
            write_json(directory / 'latest.json', row)
    except PROBLEMS as exc:
        row['error'] = str(exc)
    return row


def file_evidence(raw, roots, out):
    # 同批 A/B 共用的主機證據只讀一次，也找回容器已刪除批次的輪替日誌。
    for pattern in ('*/manifest.json', '*/*/manifest.json'):
        roots.update(path.parent for path in raw.glob(pattern))
    files = set()
    for root in roots:
        if within(str(root), raw):
            for pattern in ('supervisor.log*','worker-runtime.log*','collector.log*','_state/*.failure.json',
                            '_state/supervisor.json','_state/archive-health.json','_state/archive-progress.json',
                            'workers/[AB]/health.json','status.json'):
                files.update(root.glob(pattern))
    rows = []
    for path in sorted(files):
        if not within(str(path), raw) or path.is_symlink() or not path.is_file():
            continue
        relative = path.relative_to(raw)
        row = dict(path=str(relative))
        try:
            directory = out / 'host' / relative
            row['log'] = archive(directory, path, host_file=True)
            write_json(directory / 'latest.json', row)
        except PROBLEMS as exc:
            row['error'] = str(exc)
        rows.append(row)
    return rows


def findings(rows):
    # 各容器本次快照只算一次，主機輪替檔原文另存，以免同一條告警重複計數。
    exits, events, causes, affected = Counter(), Counter(), Counter(), Counter()
    unhealthy, oom = {}, []
    for row in rows:
        item = row['container']
        if row['decision'] == 'scope_unverified':
            continue
        if item['status'] == 'exited':
            exits[item['exit_code']] += 1
        if item['oom_killed']:
            oom.append(item['name'])
        if item['health'].get('Status') == 'unhealthy':
            probes = item['health'].get('Log', [])
            unhealthy[item['name']] = probes[-1] if probes else {}
        log = row.get('log', {})
        events.update(log.get('warning_error_events', {}))
        mentions = log.get('cause_mentions', {})
        causes.update(mentions)
        affected.update(mentions.keys())
    return dict(exits=dict(exits), unhealthy=unhealthy, oom_killed=oom, warning_error_events=dict(events.most_common()),
                cause_mentions={k:dict(lines=n, containers=affected[k]) for k,n in causes.most_common()})


def run(raw, out, mode, listed=()):
    # 所有 Docker 專案均按實際入口辨識，某個容器消失或讀取失敗可繼續其餘容器。
    report = dict(started_at=now(), raw_root=os.path.relpath(raw,out), mode=mode, containers=[], host_files=[], discovery_errors={})
    roots = set()
    ids = docker('ps','-aq','--no-trunc').split()
    report['listed_missing'] = sorted(set(listed).difference(ids, (cid[:12] for cid in ids)))
    for cid in ids:
        try:
            item = inspect_container(cid)
            if item is None:
                continue
            if mode == 'cleanup':
                item['health'].pop('Log', None)
            mounted = item['mount_type'] == 'bind' and within(item['mount'], raw)
            if mounted:
                roots.add(Path(item['mount']).resolve())
                item['exchange'] = item['exchange'] or Path(item['mount']).name
            elif not (cid in listed or cid[:12] in listed or within(item['compose_dir'], RAW.parents[2])
                      or within(item['host_output'], raw)):
                report['containers'].append(dict(container=evidence(item,raw), decision='scope_unverified'))
                continue
            row = handle(item, raw, out, mode)
            report['containers'].append(row)
            if mode == 'collect' or row['decision'] == 'removed' or 'error' in row:
                print(item['name'], row.get('error') or row['decision'], flush=True)
        except PROBLEMS as exc:
            report['discovery_errors'][cid] = str(exc)
    if mode == 'collect':
        report['host_files'] = file_evidence(raw, roots, out)
    rows = report['containers']
    report['decisions'] = dict(Counter(r['decision'] for r in rows))
    report['findings'] = findings(rows)
    captured = {r['container']['id'] for r in rows}
    report['previously_archived_ids'] = sorted(p.parent.name for p in (out/'containers').glob('*/latest.json')
                                                if p.parent.name not in captured)
    report['errors'] = len(report['discovery_errors']) + sum('error' in r for r in rows + report['host_files'])
    saved = {r['container']['id'] for r in rows if 'log' in r}
    report['docker_logs_saved'] = len(saved)
    report['listed_without_current_log'] = sorted(set(listed).difference(saved, (cid[:12] for cid in saved)))
    report['finished_at'] = now()
    path = out / (mode + '.json')
    write_json(path, report)
    print(f'{os.path.relpath(path)}  logs={len(saved)}  listed_without_log={len(report["listed_without_current_log"])}  '
          f'errors={report["errors"]}  {report["decisions"]}', flush=True)
    return int(bool(report['errors']))


def main(argv=None):
    # 主機定期回收和人工取證共用一把鎖，程序退出即釋放。
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('collect','cleanup'), help='收集全部可讀日誌，或驗證並回收退役容器')
    parser.add_argument('--raw-root', type=Path, default=RAW)
    parser.add_argument('--output', type=Path, help='預設為 raw 同層的 container-logs')
    parser.add_argument('--listed', type=Path, help='收集指定舊清單中的 01 容器並回報已消失的 ID')
    args = parser.parse_args(argv)
    raw = args.raw_root.resolve()
    out = (args.output or raw.parent/'container-logs').resolve()
    if not raw.is_dir() or raw.is_relative_to(out) or out.is_relative_to(raw):
        parser.error('raw root must exist and log output must be separate from raw')
    if args.listed and args.mode != 'collect':
        parser.error('--listed is only for collect')
    listed = set()
    if args.listed:
        listed.update(re.findall(r'^(?:[0-9a-f]{64}|[0-9a-f]{12})(?=\s|$)', args.listed.read_text(), re.M))
        if not listed:
            parser.error('no Docker IDs in --listed')
    mkdir(out)
    with (out/'.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print('01 log collection or cleanup already running', file=sys.stderr)
            return 1
        return run(raw, out, args.mode, listed)


if __name__ == '__main__':
    try:
        sys.exit(main())
    except PROBLEMS as error:
        sys.exit(str(error))
