"""離線重現 8e7bdfb 的跨階段行為。每個案例獨立建立暫存批次，只印觀察值。"""
import asyncio
from contextlib import closing
import csv
from importlib import import_module
import json
import logging
from pathlib import Path
import sqlite3
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / 'tests')]
from common import LOG, configure_logging
from test_binance_depth_health import depth
from test_continuous_archive import DAY, MID, book, cohorts, merge, norm, old, publish, read, seal, trade
from test_pipeline_boundaries import DAY_US, compare, csv_file, raw_fixture
from raw_history.lib.output import build
from raw_history.lib.sources import select

Worker = import_module('01_collector.runtime.worker').Worker
RestSchedule = import_module('01_collector.runtime.network.rest_schedule').Schedule
MARKET = 'binance-futures'
SYMBOL = 'BTCUSDT'
DATE = '2024-01-01'
END = MID + 50_000_000


def config(tokens=('BTC',), channel='trade'):
    # 固定市場與原生來源，避免把其他商品的空檔算進案例。
    return old.group_config('binance', settings=dict(tokens=list(tokens), markets={MARKET: [channel]}))


def attach(root, archive, name, cfg, start=MID):
    # 採用正式登記流程，只在測試目錄固定啟動時間。
    batch = root / name / cfg['family']
    batch.parent.mkdir(parents=True)
    new = not (archive / 'manifest.json').is_file()
    cohorts.attach(batch, archive, cfg)
    for folder in ([batch, archive] if new else [batch]):
        path = folder / 'manifest.json'
        publish(path, dict(read(path), started_us=start))
    return batch


def window(source, out, start=MID, end=END, family='binance'):
    # 重播同一事件窗，每次都使用尚未存在的輸出目錄。
    return norm.replay(norm.mapper_for(family), source, out, start=start, end=end)


def delta(previous, last, order):
    # 兩條分支在共同後繼處設定相同的絕對價量。
    record = depth(previous, last)
    payload = json.loads(record['raw'])
    stamp = MID // 1000 + last
    payload['data'].update(b=[['99', str(last)]], E=stamp, T=stamp)
    return dict(record, raw=json.dumps(payload), local_timestamp=MID + order * 1000)


def branch(root, fork, workers):
    # 只改 B 席中間兩筆，保持快照、A 席和匯合後的行情完全相同。
    archive = root / 'merged/binance'
    batch = attach(root, archive, 'one', old.config())
    snap = dict(exchange=MARKET, symbol=SYMBOL, channel='depthSnapshot', kind='rest', session='rest',
                raw=json.dumps(dict(lastUpdateId=100, bids=[['99', '1']], asks=[['101', '3']])),
                time_unit='ms', request_id='test', generation=1, request_started_us=MID + 1000,
                local_timestamp=MID + 2000)
    chain = [delta(99, 100, 3), delta(100, 110, 4), delta(110, 130, 6), delta(130, 150, 8), delta(150, 170, 9)]
    alternate = [chain[0], delta(100, 115, 5), delta(115, 130, 7), *chain[3:]]
    seal(batch, 'A', [snap, *chain])
    seal(batch, 'B', alternate if fork else chain)
    merged = merge.merge_once(archive)
    with closing(sqlite3.connect((archive / '_state/merge.sqlite').as_uri() + '?mode=ro', uri=True)) as db:
        proof = db.execute('SELECT before_u,after_u FROM fork_proofs').fetchall()
        protection = db.execute('SELECT count(*) FROM fork_protection').fetchone()[0]
        requests = db.execute('SELECT count(*) FROM snapshot_requests').fetchone()[0]
    report = norm.replay(norm.mapper_for('binance'), archive, root / 'csv', binance_workers=workers)
    with next((root / 'csv' / MARKET / 'quotes').glob('*.csv')).open() as handle:
        quantities = [row['bid_amount'] for row in csv.DictReader(handle)]
    return dict(raw=report['raw_records'], status=report['status'], quality=report['data_quality'],
                issues=report['mapper_issues'], bid_amount=quantities, proof=proof,
                snapshot_requests=requests, protection=protection, gaps=merged['merged_sequence_gaps'])


def forks(root):
    # 核對 01、02 及 03。此處的參考側是無分岔對照組。
    result = {name: branch(root / name, fork, workers)
              for name, fork, workers in [('control', False, 1), ('fork', True, 1), ('fork_2', True, 2)]}
    report = compare.compare(root / 'fork/csv', root / 'control/csv', root / 'comparison', MID, END)
    row = next(r for r in report['results'] if r['exchange'] == MARKET and r['type'] == 'quotes')
    result['vs_control'] = dict(local=row['ours']['rows'], control=row['tardis']['rows'],
                                matched=row['exact_event_rows_matched'])
    return result


class Reply:
    """模擬成功的 REST 回應，沒有外部連線。"""
    status = 200
    headers = {}

    async def text(self):
        # 只有新批次訂閱 ETH。
        return '{"symbol":"ETHUSDT","openInterest":"7.000","time":1704067200000}'

    async def __aenter__(self):
        # 符合 worker 所需的非同步上下文介面。
        return self

    async def __aexit__(self, *args):
        # 保留 worker 拋出的錯誤。
        return False


def lease(root):
    # 兩份真實排程共用一個暫存庫，僅讓新增的 ETH 任務到期。
    path = root / 'quota.sqlite'
    prior = config(channel='openInterest')
    current = config(('BTC', 'ETH'), 'openInterest')
    spool = []
    with closing(RestSchedule(path, prior)) as a, closing(RestSchedule(path, current)) as b:
        with b.db:
            b.db.execute("UPDATE jobs SET due=CASE WHEN symbol='ETHUSDT' THEN 0 ELSE NULL END")
        worker = SimpleNamespace(config=prior, stats={f'{MARKET}/{SYMBOL}/openInterest': dict(received=0)},
                                 rest_http=SimpleNamespace(get=lambda *args, **kwargs: Reply()),
                                 generation='old', proxy=None, schedule=a, owner='old/A',
                                 spool=SimpleNamespace(emit=lambda row: spool.append(row) or 1, written=1))
        job = a.claim(worker.owner, lambda *args: Worker.rest_ready(worker, *args))
        if job is None:
            return dict(claimed=None)
        try:
            asyncio.run(Worker.request(worker, job))
        except KeyError as exc:
            return dict(claimed=job['id'], emitted=len(spool), error=repr(exc))
        return dict(claimed=job['id'], emitted=len(spool))


def first_trade(root):
    # 固定兩席都已經交付第一筆，驗證接收水位達到第 180 秒。
    archive = root / 'merged/binance'
    batch = attach(root, archive, 'one', config())
    for slot in ('A', 'B'):
        seal(batch, slot, [trade(1, 1000)], DAY + 180)
    merge.merge_once(archive)
    return batch, archive


def settings_change(root):
    # 同一個 seq 與事件窗，只附加較晚開始的第二批設定。
    _, archive = first_trade(root)
    result = {}
    for symbol in (SYMBOL, 'ETHUSDT'):
        row = dict(id='1', timestamp=MID + 1000, local_timestamp=MID + 1000, price='100.000001', amount='2', side='buy')
        csv_file(root / 'ref', MARKET, 'trades', DATE, symbol, [row])
        csv_file(root / 'ref', MARKET, 'trades', '2023-12-31', symbol, [])
    for name in ('before', 'after'):
        if name == 'after':
            attach(root, archive, 'two', config(('BTC', 'ETH')), MID + 200_000_000)
        report = window(archive, root / name)
        res = compare.compare(root / name, root / 'ref', root / ('cmp-' + name), MID, END)
        total = res['coverage_by_market_type'][0]
        result[name] = dict(seq=report['inputs'][0]['sealed_through_seq'], rows=sum(report['rows'].values()),
                            matched=total['matched'], reference=total['reference'],
                            pairs={v['symbol']: v['assessment'] for v in res['results']})
    return result


def overlap(root):
    # 兩個獨立運行中的歸檔持有相同快照和增量，啟動時間相差 100 微秒。
    parent = root / 'many'
    cfg = old.group_config('bybit', settings=dict(tokens=['BTC'], markets={'bybit': ['orderbook.50']}))
    for i in range(2):
        archive = parent / f'archive-{i}'
        batch = attach(root, archive, f'one-{i}', cfg, MID + i * 100)
        for slot in ('A', 'B'):
            seal(batch, slot, [book(1, 2, True), book(2, 3, False)], DAY + 180)
        merge.merge_once(archive)
    result = {}
    for name, source in [('one', archive), ('both', parent)]:
        try:
            report = window(source, root / name, family='bybit')
            result[name] = dict(status=report['status'], rows=sum(report['rows'].values()))
        except ValueError as exc:
            result[name] = str(exc)
    return result


def legacy(root):
    # 舊式同一 session 用 snapshot_begin 和 generation 配對，沒有 request_started_us。
    begin = dict(old.event('depth@0ms', 100, local=MID), kind='event', event='snapshot_begin', generation=1)
    snap = dict(begin, kind='rest', channel='depthSnapshot', raw=json.dumps(dict(
        lastUpdateId=100, bids=[['99', '1'], ['98', '3']], asks=[['101', '1'], ['102', '3']])))
    snap.pop('event')
    rows = [begin, snap, *(delta(n - 1, n, n) for n in range(101, 104))]
    raw_fixture(root / 'input', rows, dict(markets=[MARKET]))
    build(select([root / 'input'], 'binance'), root / 'history')
    result = {}
    for name in ('input', 'history'):
        report = norm.replay(norm.mapper_for('binance'), root / name, root / (name + '-out'))
        result[name] = dict(raw=report['raw_records'], quotes=sum(report['rows'].values()),
                            issues=report['mapper_issues'], detail=[w.get('detail') for w in report['recovery_warnings']])
    return result


def late(root):
    # 第二筆事件屬於原時窗，接收時間晚於第一次驗證的水位。
    batch, archive = first_trade(root)
    result = {}
    for name in ('first', 'rerun'):
        if name == 'rerun':
            for slot in ('A', 'B'):
                seal(batch, slot, [trade(2, 190_000_000)], DAY + 360, first=2)
            merge.merge_once(archive)
        report = window(archive, root / name)
        result[name] = dict(latest=read(archive / '_state/verified.json')['seq'],
                            selected=report['inputs'][0]['sealed_through_seq'], rows=sum(report['rows'].values()))
    latest = norm.replay(norm.mapper_for('binance'),archive,root/'latest',start=MID,end=END,as_of='latest')
    result['latest'] = dict(selected=latest['inputs'][0]['sealed_through_seq'],rows=sum(latest['rows'].values()))
    report = window(archive, root / 'next', END, MID + 230_000_000)
    result['next_revisions'] = report.get('revisions')
    return result


def revision(root):
    # Binance 參考檔有昨日事件，提供一份完整覆蓋昨日的 Bybit 報告測試錯誤選入。
    start = MID + DAY_US
    stamp = start // 1000 + 2
    raw_fixture(root / 'today', [trade(2, DAY_US + 2000, T=stamp, E=stamp)], config())
    window(root / 'today', root / 'ours', start, start + DAY_US)
    cfg = old.group_config('bybit', settings=dict(tokens=['BTC'], markets={'bybit': ['orderbook.50']}))
    raw_fixture(root / 'other', [book(1, 2, True)], cfg)
    window(root / 'other', root / 'history', MID, start, 'bybit')
    row = dict(id='1', timestamp=MID + 1000, local_timestamp=start + 180_000_000, price='100', amount='2', side='buy')
    csv_file(root / 'ref', MARKET, 'trades', '2024-01-02', SYMBOL, [row])
    report = compare.compare(root / 'ours', root / 'ref', root / 'cmp', start, start + DAY_US,
                             require_normalization_report=True, local_history=root / 'history')
    sub = report['revisions'][DATE]
    rows = read(root / 'cmp' / sub['output'])['results'] if 'output' in sub else []
    return dict(main=report['results'][0]['exchange'], status=sub['status'],
                revision_pairs=[[r['exchange'], r['type'], r['assessment']] for r in rows])


def csv_check(root):
    # 使用真實 02 報告與一筆參考成交，所有截斷及內容變動只影響臨時檔。
    raw_fixture(root / 'input', [trade(1, 1000), trade(2, 2000)], config())
    report = window(root / 'input', root / 'ours')
    path = next((root / 'ours' / MARKET / 'trades').glob('*.csv'))
    header, one, two = path.read_text().splitlines()
    short = header + '\n' + one + '\n'
    ref = root / 'ref' / path.relative_to(root / 'ours')
    ref.parent.mkdir(parents=True)
    ref.write_text(short)
    csv_file(root / 'ref', MARKET, 'trades', '2023-12-31', SYMBOL, [])
    result = dict(expected_rows=sum(report['rows'].values()))
    full = path.read_bytes().decode()
    cases = dict(valid=full, truncated=short, zero='', extra=short.rstrip() + ',junk\n',
                 price=full.replace('100.000001', '200.000001'), time=full.replace(str(MID + 1000), 'bad'))
    for name, content in cases.items():
        path.write_text(content)
        try:
            outcome = compare.compare(root / 'ours', root / 'ref', root / name, MID, END,
                                      require_normalization_report=True)
        except ValueError as exc:
            result[name] = repr(exc)
            continue
        pair = outcome['results'][0]
        total = outcome['coverage_by_market_type'][0]
        result[name] = dict(assessment=pair['assessment'], observed=pair.get('ours', {}).get('rows'),
                            invalid=total['invalid_pairs'], status=total['coverage_status'],
                            id_coverage=total['reference_coverage'], content=pair.get('ids_with_matching_content'))
    return result


def main():
    # 暫存資料夾在各案例結束時回收，JSON 只保留可重現的欄位。
    configure_logging()
    LOG.setLevel(logging.WARNING)
    result = {}
    for case in (forks, lease, settings_change, overlap, legacy, late, revision, csv_check):
        with TemporaryDirectory() as work:
            result[case.__name__] = case(Path(work).resolve())
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == '__main__':
    main()
