"""以 01 正式每日 gzip 寫入器及收據格式，發布獨立、不可續寫的重播快照。"""
from importlib import import_module
from collections import Counter
from contextlib import closing, ExitStack
import hashlib
import json
import os
from pathlib import Path
import tempfile
import time

from common.contracts import digest, cohort, publish_prefix
from common.native import fingerprint, stable_json
from common import LOG, utc
from common.raw_reader import continuous_snapshot
from .combine import WINDOW_US, boundaries, combine
from .inventory import read, relative
from .report import edges
from .sources import records


state = import_module('01_collector.runtime.state')
archive = import_module('01_collector.storage.archive.channels')


def configuration(sources):
    # 合併各批實際配置，保留有設定卻沒收到行情的商品，避免沿用今天的預設清單。
    markets, settings = set(), {}
    for src in sources:
        cfg = src.manifest.get('config', {})
        markets.update(cfg.get('markets', []))
        if src.manifest.get('exchange'):
            markets.add(src.manifest['exchange'])
        for market, options in cfg.get('market_settings', {}).items():
            markets.add(market)
            target = settings.setdefault(market, dict(symbols=[], channels=[]))
            for name in target:
                target[name] = sorted(set(target[name]) | set(options[name]))
    config = dict(family=sources[0].info['exchange'], markets=sorted(markets), market_settings=settings,
                  symbols=sorted({s for entry in settings.values() for s in entry['symbols']}))
    config['config_hash'] = fingerprint(config)
    return config


def block(root, db, rows, first):
    # 跨午夜仍只按原接收日歸檔。小段讀回驗證後才一起提交目錄、商品清單及原文摘要。
    members = {}
    expected = first
    sha, size = hashlib.sha256(), 0
    with ExitStack() as stack:
        for row in rows:
            if row['seq'] != expected:
                raise ValueError(f'non-contiguous output seq, expected {expected}')
            day = utc(row['local_timestamp'])
            if day not in members:
                members[day] = archive.DailyMember(root, db, day, expected)
                stack.callback(members[day].close)
            line = stable_json(row).encode() + b'\n'
            members[day].add(expected, line, row)
            sha.update(line)
            size += len(line)
            expected += 1
            if expected-first >= 65536 or size >= 32*1024**2 or len(members) >= 4:
                break
    if not members:
        return 0
    last, digest = expected-1, sha.hexdigest()
    archive.verify(root, [member.entry() for member in members.values()], first, last, digest)
    name = f'{first:020d}.jsonl'
    with db:
        for member in members.values():
            member.commit(db, name)
        db.execute('INSERT INTO sources VALUES(?,?,?,?,1)', (name, first, last, digest))
    return last


def write_archive(root, run_id, sources, scratch, counts, policy=None):
    # 交易只涵蓋封段目錄。耗時的輸入、壓縮和讀回不占用任何採集中的寫鎖。
    seq = 0
    with closing(archive.catalog(root, run_id)) as db, closing(combine(sources, scratch, counts, policy)) as rows:
        while last := block(root, db, rows, seq+1):
            seq = last
        if not seq or seq != counts['written']:
            raise ValueError('missing market records or inconsistent archive count')
        through = max(s.info.get('through_us', s.info['last_us']+1) for s in sources)
        with db:
            db.execute('INSERT INTO verified VALUES(?,?)', (seq, through))
            publish_prefix(db,seq,through,source_history(sources))
        days = dict(db.execute('SELECT day,rows FROM days ORDER BY day'))
        if sum(days.values()) != seq:
            raise ValueError('daily row count mismatch')
    state.publish(root/'_state/verified.json', dict(run_id=run_id, seq=seq, through_us=through))
    return days


def source_history(sources):
    # 已釘選連續歸檔採用對應版本，舊 run 的設定缺少生效證據時單獨標記。
    result = []
    for src in sources:
        m = dict(src.manifest)
        if m.get('continuous') and src.info.get('layout')!='worker' and (src.root/'archive/catalog.sqlite').is_file():
            continuous_snapshot(src.root,m,None,None,as_of_seq=src.info.get('seq') or getattr(src,'high',None))
        entries = m.get('configuration_history',{}).get('cohorts',[])
        if entries:
            result.extend(entries)
        else:
            item = cohort(m)
            item.update(from_us=item['from_us'] or src.info['first_us'],
                        to_us_exclusive=item['to_us_exclusive'] or src.info['last_us']+1,
                        evidence='manifest' if item['identity'] else 'legacy_unverified')
            result.append(item)
    return result


def replay_warnings(root, report):
    # 大型重播必須連同完整附檔逐筆審核，超過內嵌範例的失效快照不能略過。
    detail = report.get('warning_detail')
    if not detail:
        yield from report['recovery_warnings']
        return
    path = root/'recovery_warnings.jsonl'
    if detail['path']!=path.name or digest(path)!=detail['sha256']:
        raise ValueError('history warning digest mismatch')
    count = 0
    with path.open(encoding='utf-8') as f:
        for count,line in enumerate(f,1):
            yield json.loads(line)
    if count!=report['warning_count'] or count!=detail['rows']:
        raise ValueError('history warning count mismatch')


def verify_replay(root, family, n):
    # 歷史版本先以正式 02 讀完，缺少舊快照請求證據或原文守恆失敗不得發布。
    norm = import_module('02_normalize_tardis.normalization')
    with tempfile.TemporaryDirectory(dir=root.parent) as temp:
        r = norm.replay(norm.mapper_for(family),root,Path(temp)/'check')
        if r['raw_records']!=n or r['status']=='failed':
            raise ValueError('history replay failed')
        for warning in replay_warnings(Path(temp)/'check',r):
            if warning.get('channel')=='depthSnapshot' and warning.get('reason')=='invalid payload':
                raise ValueError('unusable depth snapshot in history')
        return dict(status=r['status'],rows=sum(r['rows'].values()),issues=r['mapper_issues'],warnings=r['warning_count'])


def materialize(root, sources, scratch, policy=None):
    # 新身分只代表本次靜態重播，不能把成功轉檔說成全時段零缺口。
    state.initialize_run(root, configuration(sources), continuous=True)
    m = read(root/'manifest.json')
    counts = Counter(read=0, written=0, duplicates=0, cross_input_duplicates=0, control=0, split_extra=0)
    days = write_archive(root, m['run_id'], sources, scratch, counts, policy)
    spans = boundaries(sources)
    report = dict(run_id=m['run_id'], exchange=m['config']['family'], counts=dict(counts), days=days,
                  inputs=[s.info for s in sources], boundaries=spans)
    end = max(s.info['last_us'] for s in sources) + 1
    health = dict(data_quality='unverified', history_snapshot=True, boundaries=len(spans),
                  separated=sum(b['separation_us'] > 0 for b in spans))
    m.update(status='stopped', raw_records=counts['written'], history_snapshot=True, health_at_stop=health,
             started_us=min(s.info['first_us'] for s in sources), ended_us=end-1, capture_end_us_exclusive=end,
             capture_end_basis='last_observed_receive', finalized_us=time.time_ns()//1000)
    state.publish(root/'manifest.json', m)
    continuous_snapshot(root, m, None, None)
    if m['sealed_through_seq'] != counts['written']:
        raise ValueError('02 snapshot watermark mismatch')
    report['replay_check'] = verify_replay(root,report['exchange'],counts['written'])
    state.publish(root/'history.json',report)
    return report


def groups(sources):
    # 以現有副本窗口區分孤立時段，避免 02 把相隔數日的兩本訂單簿當成同一段。
    if len(sources) == 1:
        return [sources]
    spans = []
    for index, src in enumerate(sources):
        edges(src)
        sampled = src.info.pop('edges', [])
        if sampled:
            start = min(block['first'][1] for block in sampled)
            end = max(block['last'][1] for block in sampled)
        else:
            # 早期交錯分檔不可由檔名判定首尾。
            for _ in records(src):
                pass
            start, end = src.info['first_us'], src.info['last_us']
        spans.append((start, end, index))
    result, high = [], 0
    for start, end, index in sorted(spans):
        if not result or start > high + WINDOW_US:
            result.append([])
        result[-1].append(index)
        high = max(high, end)
    return [[sources[i] for i in sorted(group)] for group in result]


def split_snapshot(root, partitions):
    # 同一個 02 輸入目錄下分段重播，重建 book 和 ticker。每個子目錄有自己的正式 seq。
    root.mkdir()
    parts, sources, counts = [], [], Counter()
    previous = None
    for i, group in enumerate(partitions, 1):
        path = root/f'period-{i:03}'
        scratch = root.parent/'seen.sqlite'
        result = materialize(path, group, scratch)
        scratch.unlink()
        start = min(src.info['first_us'] for src in group)
        if previous is not None and start <= previous + WINDOW_US:
            raise ValueError('clock regression changed the receive overlap, review source timestamps')
        previous = max(src.info['last_us'] for src in group)
        parts.append(dict(path=path.name, run_id=result['run_id'], first_us=start, last_us=previous))
        counts.update(result['counts'])
        sources.extend(group)
    report = dict(periods=parts, counts=dict(counts), boundaries=boundaries(sources),
                  inputs=[src.info for src in sources], exchange=sources[0].info['exchange'])
    state.publish(root/'history.json', report)
    return report


def destination(sources, output):
    # 預覽和實際發布使用完全相同的目的地檢查。
    dest = output.resolve()
    if output.is_symlink() or dest.exists():
        raise FileExistsError(relative(output))
    for src in sources:
        if dest.is_relative_to(src.root):
            raise ValueError('output inside input')
    step = Path(__file__).resolve().parents[2]
    if any(dest.is_relative_to((step/name).resolve()) for name in ('01_collector','02_normalize_tardis','03_compare')):
        raise ValueError('use a separate location outside 01, 02 and 03')
    return dest


def build(sources, output):
    # 所有核對通過才在同一檔案系統改名，原有輸出絕不覆寫。
    dest = destination(sources, output)
    partitions = groups(sources)
    dest.parent.mkdir(parents=True, exist_ok=True)
    LOG.info('event=history_build inputs=%s output=%s', [s.info['path'] for s in sources], relative(output))
    with tempfile.TemporaryDirectory(dir=dest.parent, prefix='.history-') as temp:
        root = Path(temp)/'snapshot'
        if len(partitions) == 1:
            report = materialize(root, sources, Path(temp)/'seen.sqlite')
        else:
            report = split_snapshot(root, partitions)
        if os.path.lexists(dest):
            raise FileExistsError(relative(output))
        root.rename(dest)
        state.sync_directory(dest.parent)
    return report
