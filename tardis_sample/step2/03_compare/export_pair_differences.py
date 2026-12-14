"""依 03 的比對規則，將單一商品、資料類型、UTC 日的雙向差異匯出為 CSV.gz。"""
import argparse
from contextlib import closing
import csv
from datetime import date, timedelta
import gzip
import sys
import json
import os
from pathlib import Path
import sqlite3
import tempfile

if not __package__:
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
    __package__ = Path(__file__).resolve().parent.name

from common import SCHEMAS
from .csv_input import read_rows, receipt_for
from .discovery import files, timestamp
from .engine import load
from .event_window import (CsvIdentityError, References, Scope, normalization, report_version, signature,
                           upstream_summary, verify_report)


def differences(db, side, other, channel):
    # 逐筆輸出多重集合的差額，同一內容只多出數次時保留次數。
    reason = "'unmatched_event'"
    if channel == "trades":
        reason = f"""CASE WHEN EXISTS (SELECT 1 FROM {other} peer WHERE peer.k=a.k)
                          THEN 'id_content_mismatch' ELSE 'only_id' END"""
    return db.execute(f"""
        SELECT a.k, a.v, a.n-coalesce(b.n,0),
               CASE WHEN b.n IS NOT NULL THEN 'extra_copies' ELSE {reason} END
        FROM {side} a LEFT JOIN {other} b ON b.k=a.k AND b.v=a.v
        WHERE a.n>coalesce(b.n,0) ORDER BY a.k, a.v
    """)


def write_side(db, writer, side, other, channel, market, symbol):
    # 完整匯出保留多重集合次數和原有欄位。
    for key, value, count, kind in differences(db, side, other, channel):
        fields = json.loads(value)
        if channel == "trades":
            fields.insert(0, key)
        writer.writerow([side, kind, count, market, symbol, *fields])


def peer_example(db, other, channel, fields, key, values, reason):
    # 同成交 ID 可直接對照；無 ID 事件同時間的候選只作診斷，不計為匹配。
    if reason in ('extra_copies', 'only_id'):
        return {}
    if channel == 'trades':
        query, params = f'SELECT v FROM {other} WHERE k=? LIMIT 2', (key,)
        basis = 'same_trade_id'
    else:
        # 非成交主鍵是 ASCII JSON 陣列，第一欄為事件時間。以前綴取索引範圍，末端逗號避免誤選較長時間戳。
        prefix = json.dumps([values[0]])[:-1] + ','
        query = f"SELECT v FROM {other} WHERE k BETWEEN ? AND ? LIMIT 2"
        params, basis = (prefix, prefix + '\uffff'), 'same_timestamp_candidate'
    candidates = db.execute(query, params).fetchall()
    if len(candidates) != 1:
        return {'peer': 'multiple_candidates' if candidates else 'no_candidate'}
    other_values = json.loads(candidates[0][0])
    return {'peer': basis, 'changed_fields': {
        field: {'this': left, 'peer': right}
        for field, left, right in zip(fields, values, other_values) if left != right}}


def samples(db, channel, fields, limit):
    # 每側、每種原因獨立取前 N 種內容，總數仍涵蓋所選時間窗所有差額。
    result = {}
    for side, other in (('ours', 'tardis'), ('tardis', 'ours')):
        reasons = {}
        for key, value, count, reason in differences(db, side, other, channel):
            group = reasons.setdefault(reason, {'unmatched_rows': 0, 'examples': []})
            group['unmatched_rows'] += count
            if len(group['examples']) < limit:
                values = json.loads(value)
                example = dict(zip(fields, values))
                if channel == 'trades':
                    example['id'] = key
                example['unmatched_count'] = count
                example.update(peer_example(db, other, channel, fields, key, values, reason))
                group['examples'].append(example)
        result[side] = reasons
    return result


def inputs_and_window(args, cache, report):
    # 限定單一 UTC 日，所有時間窗使用含起點、不含終點的規則。
    key = (args.market, args.channel, args.date.isoformat(), args.symbol)
    for root in (args.ours,args.tardis):
        if not root.is_dir():
            raise NotADirectoryError(root)
    own, ref = files(args.ours),files(args.tardis)
    low = timestamp(f"{args.date}T00:00:00Z")
    high = timestamp(f"{args.date + timedelta(days=1)}T00:00:00Z")
    start = low if args.start is None else timestamp(args.start)
    end = high if args.end is None else timestamp(args.end)
    if not low <= start < end <= high:
        raise ValueError("抽樣時間窗必須在所選 UTC 日內")
    series = args.market,args.channel,args.symbol
    scope = Scope(report,own,ref,start,end)
    spans = scope.intervals(series,start,end) if series in scope.spans or scope.basis=='configured' else [(scope.start,scope.end)]
    if not spans and args.sample is None:
        raise ValueError('no configured interval for this series and window')
    refs = References(ref,cache,read_rows,SCHEMAS,time_fields=(2,3))
    paths, missing = refs.selection(key,spans)
    inputs = dict(ours=own.get(key),tardis=paths)
    if inputs['ours'] is not None:
        refs.signatures[inputs['ours']] = signature(inputs['ours'])
    if args.sample is None and not all(inputs.values()):
        raise ValueError(f"完整匯出需要兩側檔案：{key} {inputs}")
    return inputs,start,end,spans,missing,refs.signatures


def export(args):
    # 兩種模式共用相同的 UTC 時窗、欄位與多重集合，可直接對回 03。
    version = report_version(args.ours)
    report = normalization(args.ours,getattr(args,'require_normalization_report',False))
    verify_report(args.ours,version)
    try:
        return export_inputs(args,report,version)
    except CsvIdentityError as exc:
        if args.sample is None:
            raise
        verify_report(args.ours,version)
        print(json.dumps(dict(assessment='invalid_input',diagnostics=[exc.detail],
                              upstream=upstream_summary(report,args.ours)),ensure_ascii=False))


def sample_result(db, args, stats, fields, start, end, spans, missing):
    # 對單一商品的有效窗口抽樣，缺側及無有效區間均有明確狀態。
    result = dict(market=args.market, channel=args.channel, symbol=args.symbol,
                  start_us=start, end_us_exclusive=end, event_intervals_us=spans,
                  missing_reference_receive_dates=missing, inputs=stats)
    if not spans:
        result['assessment'] = 'outside_configured_interval'
    elif all(s['exists'] for s in stats.values()):
        result['differences'] = samples(db, args.channel, fields, args.sample)
    else:
        result['missing_files'] = [side for side, s in stats.items() if not s['exists']]
        result['available_examples'] = {}
        for side, info in stats.items():
            if info['exists']:
                rows = db.execute(f'SELECT k,v,n FROM {side} ORDER BY k,v LIMIT ?', (args.sample,))
                result['available_examples'][side] = [
                    dict(zip(fields, json.loads(v)), copies=n, **({'id': k} if args.channel == 'trades' else {}))
                    for k, v, n in rows]
    return result


def verify_inputs(root,version,signatures):
    # 完整匯出與差異抽樣在發布前再次核對兩側所有輸入身分。
    verify_report(root,version)
    if any(signature(path)!=value for path,value in signatures.items()):
        raise ValueError('CSV changed during comparison')


def export_inputs(args, report, version):
    # 所有差異先存入暫存目錄，來源身分與報告版本通過核對才發布。
    output = args.output
    scratch_dir = None
    if output is not None:
        if output.exists():
            raise FileExistsError(output)
        output.parent.mkdir(parents=True, exist_ok=True)
        scratch_dir = output.parent
    fields = (['timestamp', 'side', 'price', 'amount'] if args.channel == 'trades' else [
        k for k in SCHEMAS[args.channel] if k not in ('exchange', 'symbol', 'local_timestamp')])
    with tempfile.TemporaryDirectory(dir=scratch_dir) as scratch:
        cache = args.reference_index or Path(scratch)/'reference.sqlite'
        inputs,start,end,spans,missing,signatures = inputs_and_window(args,cache,report)
        pending = Path(scratch) / "diff.csv.gz"
        with closing(sqlite3.connect(Path(scratch) / "index.sqlite")) as db:
            stats = {}
            for side, path in inputs.items():
                db.execute(f"CREATE TABLE {side}(k TEXT,v TEXT,n INTEGER,local INTEGER,state TEXT,"
                           "PRIMARY KEY(k,v)) WITHOUT ROWID")
                stats[side] = load(db,path,args.channel,side,start,end,spans,signatures,
                                           receipt_for(report,path) if side=='ours' else None)
            if args.sample is not None:
                result = sample_result(db,args,stats,fields,start,end,spans,missing)
                verify_inputs(args.ours,version,signatures)
                result['upstream'] = upstream_summary(report,args.ours)
                print(json.dumps(result, indent=2, ensure_ascii=False))
                return
            header = (['id'] if args.channel == 'trades' else []) + fields
            with gzip.open(pending, "wt", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(["source", "reason", "unmatched_count", "exchange", "symbol", *header])
                write_side(db, writer, "tardis", "ours", args.channel, args.market, args.symbol)
                write_side(db, writer, "ours", "tardis", args.channel, args.market, args.symbol)
        # 完整寫完後才發布，並行執行也不覆寫既有差異檔。
        verify_inputs(args.ours,version,signatures)
        os.link(pending, output)


def main():
    # 每次處理一組，允許先定位最需要檢查的市場與商品。
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ours", type=Path, required=True)
    parser.add_argument("--tardis", type=Path, required=True)
    parser.add_argument("--market", required=True)
    parser.add_argument("--channel", choices=sorted(SCHEMAS), required=True)
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--require-normalization-report",action="store_true",help="排程須有已完成的 02 報告")
    parser.add_argument("--reference-index", type=Path, help="共用 03 的參考檔日期索引")
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--start", help="含起點的 ISO 時間或 epoch 微秒")
    parser.add_argument("--end", help="不含終點的 ISO 時間或 epoch 微秒")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--output", type=Path, help="新的 .csv.gz 路徑")
    mode.add_argument("--sample", type=int, help="每側每種差異最多顯示幾個例子，輸出 JSON")
    args = parser.parse_args()
    if args.sample is not None and args.sample < 1:
        parser.error("--sample 必須是正整數")
    export(args)


if __name__ == "__main__":
    main()
