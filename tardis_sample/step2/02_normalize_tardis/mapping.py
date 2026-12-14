"""原始序列暖機、執行映射及事件時窗路由。"""
from contextlib import closing
from datetime import datetime, timezone
from functools import lru_cache
from common import LOG
from common.raw_reader import check_count
from common.source_coverage import MARGIN_US
from .books.binance import BinanceBooks
from .books.bybit import BybitBooks
from .books.pending import PendingBooks
from .replay_input import RunReader

from .input_plan import check_markets


def in_window(timestamp, start, end):
    # 採用左閉右開的事件時間窗，窗前行情仍參與狀態重建。
    # 恰等於 start 的列會輸出，恰等於 end 的列留給下一個相鄰時間窗。
    return (start is None or start <= timestamp) and (end is None or timestamp < end)


@lru_cache(maxsize=128)
def format_day(day):
    # 同一 UTC 日的檔名只格式化一次，保留原有年份格式。
    return day.strftime('%Y-%m-%d')


def replay_day(us):
    # 沿用原來的微秒換算與可接受的日期範圍，包括跨午夜的接收與事件時間。
    return format_day(datetime.fromtimestamp(us / 1e6, timezone.utc).date())


def replay_run(root, manifest, mapper, writer, options, report, workers=None):
    # 每批只提交去重及報告索引，保留兩批邊界上的有效行情狀態。
    # 同一輸入批次的書簿與 ticker 持續暖機，時間窗只影響最後是否寫列。
    recover, start, end, batch_size = options
    journal = writer.journal
    journal.started(root, manifest, mapper)
    if mapper.family == 'binance':
        mapper.trades.bind(root,manifest.get('run_id'),writer.incoming,journal.append)
    mapper.reset()
    reader = RunReader(root, manifest, mapper.db, journal, mapper.reset, recover, batch_size, mapper.invalidate_source)
    if mapper.family=='bybit':
        engine = BybitBooks(mapper,reader,lambda rows:write_rows(rows,writer,reader,start,end))
    elif mapper.family=='binance':
        engine = BinanceBooks(mapper,reader)
    else:
        engine = PendingBooks(mapper,reader) if mapper.family in ('okx','coinbase') else mapper
    if engine is not mapper:
        reader.reset, reader.invalidate_source = engine.reset, engine.invalidate
    mapper.on_invalid = reader.invalid_payload
    try:
        if workers is None:
            count = consume_run(reader, engine, writer, start, end, batch_size, report)
        else:
            count = workers.consume(reader, mapper, writer, start, end, batch_size, report)
        engine.reset()
    finally:
        mapper.on_invalid = None
        if isinstance(engine,BinanceBooks):
            mapper.defer_depth = None
    check_count(root, manifest, count, True, journal)
    bound = manifest.get('sealed_through_seq',reader.committed)
    if bound is None and manifest['status'] == 'stopped':
        bound = manifest.get('raw_records')
    journal.finish_input(root,count,reader.unverified_raw_segments,bound)
    writer.journal.flush_sources()
    writer.flush_counts()
    mapper.db.commit()
    journal.db.commit()
    LOG.info('event=normalization_run_complete run=%s raw_records=%s', root, count)


def consume_run(reader, mapper, writer, start, end, batch_size, report):
    # 逐筆消費，每批清空統計暫存；產生器關閉時釋放檔案與 SQLite 讀取游標。
    # 把每筆記錄交給 mapper，定期提交統計及進度，避免整個 run 累積於記憶體。
    count = 0
    with closing(reader.records()) as records:
        for record in records:
            consume_record(record, mapper, writer, reader, start, end)
            count += 1
            report['raw_records'] += 1
            if count % batch_size == 0:
                writer.flush_counts()
                reader.db.commit()
                writer.journal.db.commit()
            if count % 100000 == 0:
                LOG.info('event=normalization_progress run=%s raw_records=%s csv_rows=%s', reader.root, count, writer.total)
    return count


def mapped_rows(mapper, record, reader):
    # 僅攔截原生解析或映射錯誤，寫 CSV 及資料庫失敗仍交給上層停止發布。
    try:
        yield from mapper.consume(record)
    except (KeyError, TypeError, ValueError, IndexError, AttributeError, OverflowError) as exc:
        reader.record_issue('invalid mapper input',record,**reader.position,detail=str(exc))


def consume_record(record, mapper, writer, reader, start, end):
    # 跨市場的批次仍是輸入配置錯誤；行情缺欄逐筆記錄，輸出錯誤則向上回報。
    # 只有映射後的事件時間落在指定窗口內才交給 writer。
    market, symbol = record['exchange'], record['symbol']
    source_mapper = getattr(mapper,'mapper',mapper)
    if (record.get('history_trade_evidence') and market in ('okex','okex-swap') and record['channel']=='trades'
            and (reader.manifest.get('history_snapshot') or reader.manifest.get('history_view'))):
        source_mapper.issues['historical_trade_overlap_unresolved'] += 1
        return
    if market and market not in source_mapper.types:
        check_markets([market], source_mapper)
    local = record['local_timestamp']
    if symbol and market and in_window(local, start, end):
        try:
            local_day = replay_day(local)
        except (OverflowError, ValueError, OSError) as exc:
            reader.record_issue('invalid local_timestamp',record,**reader.position,detail=str(exc))
            return
        writer.ensure(market, symbol, local_day)
    if market and symbol and record['kind'] in ('rest','ws','message','data'):
        if in_window(local, start-MARGIN_US if start is not None else None, end+MARGIN_US if end is not None else None):
            writer.journal.count_source(market,symbol,record['channel'],local)
    write_rows(mapped_rows(mapper,record,reader),writer,reader,start,end)


def write_rows(rows, writer, reader, start, end):
    # 即時列與已驗證的深度重排列共用事件窗、時鐘來源及 CSV 發布規則。
    for target,row in rows:
        try:
            writer.journal.observe_late(row, target, start, end)
        except (ValueError, OSError, OverflowError) as exc:
            reader.issue('invalid event timestamp', **reader.position, detail=str(exc))
            continue
        if in_window(row['timestamp'], start, end):
            try:
                event_day = replay_day(row['timestamp'])
            except (OverflowError, ValueError, OSError) as exc:
                reader.issue('invalid event timestamp', **reader.position, detail=str(exc))
                continue
            if row.get('receive_time_fallback'):
                writer.journal.fallback(event_day,row,target)
            writer.write(target, row, event_day)
