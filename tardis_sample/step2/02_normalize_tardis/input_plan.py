"""凍結交易所、接收水位與歷史視圖，持有歸檔鎖。"""
from contextlib import contextmanager
import fcntl
from datetime import datetime, timezone
import json
import os
from pathlib import Path
from common.raw_reader import read_runs
from common.segments import utc_day
from common.source_coverage import MARGIN_US
from .replay_input import plan_archive



def check_markets(markets, mapper):
    # 在建立輸出前拒絕混用不同交易所的批次。
    # 以 mapper 支援的市場清單作核對，例如同一家現貨與永續可共用入口。
    foreign = set(markets).difference(mapper.types)
    if foreign:
        raise ValueError(f'{mapper.family.capitalize()} only: unexpected markets {sorted(foreign)}')


def time_window(start, end, day):
    # 省略兩端表示全量，單側限制及 UTC 日期維持原有事件時間語義。
    # 把日期換算成相鄰 UTC 午夜的微秒邊界，供所有市場使用同一個篩選條件。
    if day is not None:
        if start is not None or end is not None:
            raise ValueError('choose --date or an explicit time window')
        midnight = datetime.strptime(utc_day(day), '%Y-%m-%d').replace(tzinfo=timezone.utc)
        start = int(midnight.timestamp()) * 1_000_000
        end = start + 86_400_000_000
    if start is not None and end is not None and start >= end:
        raise ValueError('invalid interval')
    return start, end


def checked_runs(source, mapper_class, recover, journal, day, end):
    # 建立輸出前拒絕錯誤交易所，也保留採集鎖和即時封段檢查。
    # 逐個載入 manifest，先核對各 run 的市場與可重播範圍才交給處理迴圈。
    for candidate in run_roots(Path(source)):
        # 已發布歷史至少要凍結到切點，明確序號早於切點則由歷史驗證拒絕。
        minimum = end+MARGIN_US if end is not None else None
        view = candidate/'history/view.json'
        if minimum is not None and view.is_file() and journal.selection.get('as_of_seq') is None:
            minimum = max(minimum,json.loads(view.read_bytes())['cut']['through_us'])
        root, manifest = next(read_runs(candidate.resolve(), recover, journal, day, through_us=minimum,
                                        **journal.selection))
        markets = manifest.get('config', {}).get('markets', [manifest['exchange']] if 'exchange' in manifest else [])
        check_markets(markets, mapper_class)
        plan_archive(root,manifest)
        if (root/'history').is_symlink() or (root/'history'/'view.json').is_file():
            from .history_input import history_runs
            yield from history_runs(root,manifest)
        else:
            yield root, manifest


def run_roots(source):
    # 根目錄也可直接是一個 run；多批次的路徑逐一加入磁碟計畫。
    # 從 manifest 的所在目錄辨認批次，免由目錄名稱推猜市場或時間。
    if (source / 'manifest.json').is_file():
        yield source
        return
    found = False
    if source.is_dir():
        with os.scandir(source) as entries:
            for entry in entries:
                root = Path(entry.path)
                if entry.is_dir() and (root / 'manifest.json').is_file():
                    found = True
                    yield root
    if not found:
        raise ValueError(f'no collector runs found: {source}')


def plan_inputs(journal, mapper, source, previous, recover, day, end):
    # 只有明確指定交接的兩份 manifest 可以重疊；各自保留既有的採集鎖與封段檢查。
    if previous is None:
        journal.plan(checked_runs(source, mapper, recover, journal, day, end))
        return None
    roots = [Path(p).resolve() for p in (previous, source)]
    if roots[0] == roots[1] or not all((p / 'manifest.json').is_file() for p in roots):
        raise ValueError('handover requires two distinct exchange run directories containing manifest.json')
    if any((p/'history').is_symlink() or (p/'history'/'view.json').is_file() for p in roots):
        raise ValueError('published history already includes the handover; use its merged input directly')
    runs = [next(checked_runs(p, mapper, recover, journal, day, end)) for p in roots]
    old, new = (manifest for _, manifest in runs)
    if old['status'] == 'running' or old['started_us'] > new['started_us']:
        raise ValueError('--previous-input must be the stopped, earlier run')
    journal.plan(runs, handover=True)
    return dict(previous=str(roots[0]), current=str(roots[1]), policy='pair_equal_csv_rows',
                ignored_field='local_timestamp', preferred_copy='previous', matched_rows=0)


def selection(source, previous, mode, seq):
    # 指定正式序號須唯一定位歸檔，不允許多個命名空間共用序號。
    if mode not in (None,'first-ready','latest') or (mode is not None and seq is not None):
        raise ValueError('invalid or conflicting as-of options')
    if seq is not None and (type(seq)!=int or seq<1 or previous or not (Path(source)/'manifest.json').is_file()):
        raise ValueError('--as-of-seq requires a positive verified sequence in one continuous archive')
    return dict(as_of=mode,as_of_seq=seq)


@contextmanager
def pinned_archive(root, manifest):
    # 保持實體歸檔目錄的共同鎖。首次切換只能在重播結束後改名，日常追加不受影響。
    if not manifest.get('continuous'):
        yield
        return
    fd = os.open(root,os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd,fcntl.LOCK_SH)
        current = json.loads((root/'manifest.json').read_bytes())
        if current['run_id'] != manifest['run_id'] or not os.path.samestat(os.fstat(fd),root.stat()):
            raise ValueError('archive identity changed during replay planning')
        yield
    finally:
        os.close(fd)
