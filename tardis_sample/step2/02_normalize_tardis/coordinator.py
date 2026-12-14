"""協調凍結輸入、單程序與並行重播、交接及修訂發布。"""
from collections import Counter
from contextlib import closing, ExitStack
import hashlib
from importlib import import_module
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import sqlite3
import sys
from common import LOG, STEP2_ROOT, atomic_json
from common.source_coverage import DAY_US, MARGIN_US
from .binance_workers import BinanceWorkers, OrderedReplayRequired
from .handover import merge_outputs
from .replay_report import ReplayJournal

from .csv_output import Output
from .mapping import replay_run
from .input_plan import pinned_archive, selection, plan_inputs, time_window


COMMIT = '4e98c599026c2b40c36dbee9679fe03d830dddef'
REFERENCE_MAPPER = {'binance': 'binance', 'bybit': 'bybit', 'okx': 'okex', 'coinbase': 'coinbase', 'upbit': 'upbit'}
DEFAULT_BATCH_SIZE = 4096


def reference_metadata(family):
    # 記下實際使用的原碼版本與本地檔案雜湊，離線重播不需連線。
    # 回傳的版本資訊隨正規化報告保存，供日後比對同一批 raw 的重播環境。
    root = Path(__file__).parent
    paths = [f'src/mappers/{REFERENCE_MAPPER[family]}.ts', 'src/mappers/mapper.ts',
             'src/computable/booksnapshot.ts', 'src/orderbook.ts']
    if family in ('upbit', 'coinbase'):
        paths.append('src/handy.ts')
    commit = COMMIT
    sources = {Path(p).name: {'url': f'https://github.com/tardis-dev/tardis-node/blob/{commit}/{p}',
                              'sha256': digest(root / 'reference' / Path(p).name)} for p in paths}
    local = [*root.glob('*.py'),*(root/'books').glob('*.py'),root/'mappers'/f'{family}.py',
             *(STEP2_ROOT/'common').glob('*.py')]
    return {'commit': commit, 'reviewed_on': '2026-12-14', 'sources': sources,
            'reviewed_upstream_commit': '57970f89d196c890f5b5ce55eda1cca0b20b1c3b',
            'comparison_notes': str((root / 'reference' / 'README.md').relative_to(STEP2_ROOT)),
            'policy': 'tardis_mapping_with_strict_local_book_checks',
            'implementation_sha256': {str(p.relative_to(STEP2_ROOT)): digest(p) for p in sorted(local)}}


def digest(path):
    # 以完整檔案位元組核對版本。
    # 回傳 SHA-256 十六進位字串，註解或其他位元組變更也會反映在報告中。
    return hashlib.sha256(path.read_bytes()).hexdigest()


def replay(mapper_class, source, output, recover=False, start=None, end=None, day=None, *, batch_size=DEFAULT_BATCH_SIZE, result='full', previous_input=None, binance_workers=1, as_of=None, as_of_seq=None, _frozen=None, _revision=False, _warnings=()):
    # 使用磁碟暫存索引；只有需要完整回傳物件的 Python 呼叫端載入最終 JSON。
    # 配置 writer、mapper 與重播報告共用的工作資料庫，完成後釋放暫存資源。
    requested_window = recover, start, end, day
    start, end = time_window(start, end, day)
    if batch_size < 1:
        raise ValueError('batch size must be positive')
    if binance_workers < 1 or (binance_workers > 1 and mapper_class.family != 'binance'):
        raise ValueError('binance_workers must be positive and applies only to Binance')
    with closing(sqlite3.connect('')) as scratch:
        journal = ReplayJournal(scratch)
        journal.targets = _revision if isinstance(_revision,dict) else {}
        if _frozen is None:
            journal.selection = selection(source,previous_input,as_of,as_of_seq)
            merge = plan_inputs(journal, mapper_class, source, previous_input, recover, day, end)
        else:
            source_runs, merge = _frozen
            journal.plan(source_runs(), handover=bool(merge))
            merge = dict(merge) if merge else None
            for warning in _warnings:
                journal.append(warning)
        output = Path(output)
        report = dict(contract_version=1,status='running', family=mapper_class.family, mapper_reference=reference_metadata(mapper_class.family),
                      source_limitations=mapper_class.limitations, raw_records=0, utc_date=day, start_us=start, end_us=end,
                      receive_margin_us=MARGIN_US, partition_time='message_timestamp_with_mapper_fallback',
                      note='Replay completion and source coverage are assessed separately. See inputs and source_limitations.')
        if merge:
            report['run_merge'] = merge
        if mapper_class.family == 'binance':
            report['binance_workers'] = binance_workers
        output.mkdir(parents=True, exist_ok=False)
        path = output / 'normalization_report.json'
        atomic_json(path, dict(report, inputs=[], recovery_warnings=[]))
        LOG.info('event=normalization_started exchange=%s pid=%s input=%s output=%s', mapper_class.family, os.getpid(), source, output)
        writer = Output(output, mapper_class.types, journal)
        plan = (journal.runs, dict(merge) if merge else None)
        initial_warnings = journal.warning_count
        try:
            process_runs(mapper_class, writer, (recover, start, end, batch_size), report, path, None if _revision else plan)
        except OrderedReplayRequired:
            warnings = (json.loads(v) for v, in scratch.execute('SELECT payload FROM warnings ORDER BY rowid LIMIT ?', (initial_warnings,)))
            return retry_in_order(mapper_class, output, requested_window, batch_size, result, plan, _revision, warnings)
        fields = {key: report[key] for key in ('status', 'data_quality')}
        if result == 'console':
            journal.dump(sys.stdout, fields, summary=True)
        if result == 'full':
            with path.open(encoding='utf-8') as stream:
                return json.load(stream)
        return dict(fields, raw_records=report['raw_records'], csv_rows=writer.total, output=str(output))


def retry_in_order(mapper_class, output, window, batch_size, result, plan, revision, warnings):
    # 罕見的跨商品重置須在精確序號生效。在全新目錄以原封段上限重播成功後才替換此次失敗輸出。
    LOG.warning('event=normalization_retry_ordered output=%s reason=global_mapper_reset', output)
    with TemporaryDirectory(dir=output.parent) as staging:
        retry = Path(staging) / 'ordered'
        recovered = replay(mapper_class, None, retry, *window, batch_size=batch_size, result=result,
                           _frozen=plan, _revision=revision, _warnings=warnings)
        previous = Path(staging) / 'incomplete'
        output.rename(previous)
        try:
            retry.rename(output)
        except OSError:
            previous.rename(output)
            raise
        if result != 'full':
            recovered['output'] = str(output)
        return recovered


def replay_sources(mapper_class, runs, writer, options, report, issues, workers=None):
    # 同一組重播共享成交索引，完成後釋放磁碟和檔案控制代碼，再開始下一個來源。
    index = writer.root / '.dedup.sqlite'
    try:
        with closing(sqlite3.connect(index)) as db:
            db.execute('PRAGMA temp_store=FILE')
            mapper = mapper_class(db)
            if mapper.family == 'binance' and 'run_merge' in report:
                mapper.trades = type(mapper.trades)(writer.journal.db)
            try:
                for root, manifest in runs:
                    with pinned_archive(root,manifest):
                        replay_run(root, manifest, mapper, writer, options, report, workers)
            finally:
                issues.update(mapper.issues)
                writer.close()
    finally:
        index.unlink(missing_ok=True)


def replay_pair(mapper_class, writer, options, report, issues, workers=None):
    # 各 run 只讀一次 raw，使用獨立簿、ticker 和成交索引，再合併兩邊的正規化列。
    previous, current = writer.journal.runs()
    replay_sources(mapper_class, [previous], writer, options, report, issues, workers)
    merge = report['run_merge']
    merge.update(previous_rows=writer.total, previous_raw_records=report['raw_records'])
    with TemporaryDirectory(dir=writer.root) as staging:
        incoming = Output(Path(staging), mapper_class.types, writer.journal, incoming=True)
        replay_sources(mapper_class, [current], incoming, options, report, issues, workers)
        merge.update(current_rows=incoming.total, current_raw_records=report['raw_records'] - merge['previous_raw_records'])
        merge_outputs(writer, incoming, merge)
        if writer.total != merge['previous_rows'] + incoming.total - merge['matched_rows']:
            raise ValueError('merged CSV row count does not match both replayed inputs')
        merge['output_rows'] = writer.total
        LOG.info('event=normalization_runs_merged matched_rows=%s output_rows=%s', merge['matched_rows'], writer.total)


def publish_revisions(mapper, journal, output, options, frozen):
    # 所有修訂日共用一次完整暖機，僅選取要求的日期寫出，暫存成功才整體改名。
    windows = {}
    for day in sorted(journal.revision_days):
        low,high = time_window(None,None,day)
        windows[low//DAY_US] = (day,min(high,options[2]))
    with TemporaryDirectory(dir=output) as temp:
        dest = Path(temp)/'replay'
        replay(mapper,None,dest,recover=options[0],start=min(windows)*DAY_US,
               end=windows[max(windows)][1],batch_size=options[3],result='compact',
               binance_workers=options[4],_frozen=frozen,_revision=windows)
        (dest/'days').rename(output/'revisions')
    return {day:f'revisions/{day}' for day,_ in windows.values()}


def publish_days(journal,path,report):
    # 每日統計、接收餘量與雙 run 配對分別寫入各自報告；不複製或再讀原文。
    for ordinal,(day,end) in journal.targets.items():
        folder = path.parent/'days'/day
        folder.mkdir(parents=True)
        for csv in path.parent.glob(f'*/*/{day}_*.csv'):
            target = folder/csv.relative_to(path.parent)
            target.parent.mkdir(parents=True,exist_ok=True)
            csv.rename(target)
        part = dict(report,start_us=ordinal*DAY_US,end_us=end)
        if 'run_merge' in part:
            a,b,n = journal.merge_counts[day]
            part['run_merge'] = dict(part['run_merge'],previous_rows=a,current_rows=b,matched_rows=n,output_rows=a+b-n)
        journal.selected = day
        journal.publish(folder/path.name,part)


def process_runs(mapper_class, writer, options, report, path, frozen):
    # 即使正常化失敗也發布已處理範圍，所有可恢復的缺失都進入品質報告。
    # 依計畫順序重播各個 run，將成功、缺失或致命錯誤記在同一份報告。
    journal = writer.journal
    issues = Counter()
    try:
        count = report.get('binance_workers', 1)
        with ExitStack() as stack:
            workers = None
            if count > 1:
                workspace = stack.enter_context(TemporaryDirectory(dir=writer.root))
                workers = BinanceWorkers(count, workspace)
            if 'run_merge' in report:
                replay_pair(mapper_class, writer, options, report, issues, workers)
            else:
                replay_sources(mapper_class, journal.runs(), writer, options, report, issues, workers)
        if frozen is not None and journal.revision_days:
            report['revisions'] = publish_revisions(mapper_class, journal, writer.root, (*options, count), frozen)
        report['status'] = 'completed_with_warnings' if journal.warning_count else 'complete'
    except BaseException as exc:
        report.update(status='failed', error=f'{type(exc).__name__}: {exc}')
        raise
    finally:
        report.update(mapper_issues=dict(issues), warning_count=journal.warning_count)
        mapping_issues = set(issues).difference(('duplicate_trades', 'off_book_trades', 'duplicate_coinbase_ticker_variants','native_depth_reordered','replayed_buffered_depth'))
        review = journal.warning_count or journal.source_issues or mapping_issues or report['source_limitations'] or report['status'] == 'failed'
        report['data_quality'] = 'review_required' if review else 'no_detected_issue'
        report['quality'] = quality_axes(journal,report,mapping_issues)
        if journal.targets and report['status']!='failed':
            publish_days(journal,path,report)
        else:
            journal.publish(path, report)
        LOG.info('event=normalization_finished exchange=%s status=%s rows=%s', mapper_class.family, report['status'], writer.total)


def mapper_for(family):
    # 由交易所名稱載入對應的離線 mapper。
    # 回傳 Mapper 類別，等重播建立工作資料庫後才以該連線初始化。
    return import_module(f'.mappers.{family}', __package__).Mapper



def quality_axes(journal,report,mapping_issues):
    # 處理結束、來源證據、歸檔及實際映射問題各自呈現，保留舊 data_quality。
    archive = set()
    sources = set()
    for _,m in journal.runs():
        archive.add(m.get('archive_identity','unverified_raw'))
        sources.add(m.get('configuration_history',{}).get('status','legacy_unverified'))
    return dict(processing=report['status'],archive_evidence=sorted(archive),configuration_evidence=sorted(sources),
                source_review_required=journal.source_issues,mapping_anomalies=sorted(mapping_issues),
                reference='pending_compare',accepted_scope='review_required' if report['data_quality']=='review_required'
                else 'replayed_window')
