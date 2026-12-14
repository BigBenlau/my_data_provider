"""Binance 同一份原文以單程序及多程序重播的等價性。"""
from decimal import Decimal
from contextlib import closing
from importlib import import_module
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from test_replay_options import MS, STAGE, jsonl, manifest, norm, tables, trade
from common import binance, dec, utc


def event(seq, symbol, channel, payload, market='binance-futures', local=None):
    # 產生有固定本機時間的 Binance WS 封裝。
    data = dict(s=symbol, **payload)
    return dict(seq=seq, kind='ws', exchange=market, symbol=symbol, channel=channel, session='merged',
                local_timestamp=(MS+seq)*1000 if local is None else local,
                raw=json.dumps(dict(stream=f'{symbol.lower()}@{channel}', data=data)))


def book(seq, symbol, **values):
    # 保留非常小的十進位數、尾零以及可選事件時間。
    return event(seq, symbol, 'bookTicker', dict(dict(a='2.1000', A='0.00000000000000000001', b='1', B='4', u=seq), **values))


def run_input(root, records, start=1):
    # 實際寫成舊版可讀的封段，正式 reader 仍會檢查 seq 缺口。
    manifest(root, 'binance', records[-1]['seq'], started_us=start,
             config=dict(markets=['binance', 'binance-futures']))
    (root/'raw/1.jsonl').write_bytes(jsonl(records))
    return root


class BinanceWorkerTests(unittest.TestCase):
    def setUp(self):
        # 每個比較使用獨立的 run 和兩份新的輸出目錄。
        work = TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.work = Path(work.name)

    def compare(self, source, **kwargs):
        # 逐位元組比 CSV，依來源鍵核對統計，警告則保留發生次序。
        reports = []
        for workers in (1, 2):
            reports.append(norm.replay(norm.mapper_for('binance'), source, self.work/str(workers),
                                       binance_workers=workers, batch_size=3, **kwargs))
        self.assertEqual(tables(self.work/'1'), tables(self.work/'2'))
        for report in reports:
            report.pop('binance_workers')
            for key in ('receive_time_fallbacks', 'late_event_days'):
                report[key].sort(key=lambda row: json.dumps(row, sort_keys=True))
        self.assertEqual(*reports)
        return reports[0]

    def test_book_ticker_converts_each_field_once(self):
        # 協議檢查與 mapper 共用 Decimal，採集端仍可取得原始字典。
        raw = book(1, 'BTCUSDT')
        data = json.loads(raw['raw'])['data']
        self.assertIs(binance.validate(data, 'bookTicker', 'BTCUSDT'), data)
        self.assertIsInstance(data['A'], str)
        with closing(sqlite3.connect(':memory:')) as db, patch.object(binance, 'dec', wraps=dec) as parse:
            mapper = norm.mapper_for('binance')(db)
            with patch.object(import_module(mapper.__module__), 'dec', side_effect=AssertionError):
                [(target, row)] = mapper.consume(raw)
        self.assertEqual(parse.call_count, 4)
        self.assertEqual((target, row['ask_amount'], row['timestamp']), ('book_ticker', Decimal('1e-20'), raw['local_timestamp']))

    def test_gaps_conflicts_and_handover(self):
        # 缺段須重置全部商品的 ticker，跨 run 同 ID 衝突及副本由固定的擁有者處理。
        trade = dict(t=22, p='7', q='0.3', m=False, T=MS)
        tick = dict(c='8', E=MS)
        old = run_input(self.work/'old', [book(1,'BTCUSDT'), book(2,'ETHUSDT'), event(3,'BTCUSDT','ticker',tick),
                        event(4,'ETHUSDT','ticker',tick), event(5,'BTCUSDT','trade',trade),
                        event(8,'ETHUSDT','ticker',tick), book(9,'BTCUSDT', A='NaN'), book(10,'ETHUSDT', b='bad')])
        new = run_input(self.work/'new', [book(1,'ETHUSDT'), event(2,'BTCUSDT','trade',trade),
                        event(3,'BTCUSDT','trade',dict(trade, p='8'))], start=2)
        report = self.compare(new, previous_input=old)
        self.assertEqual(report['mapper_issues']['trade_id_conflict'], 1)
        self.assertGreater(report['run_merge']['matched_rows'], 0)

    def test_late_revision_keeps_its_source_bounds(self):
        # 遲到行情觸發前一日完整重算，確認兩份結果與來源計數一致。
        records = [book(1, 'BTCUSDT', E=MS-1000), book(2, 'ETHUSDT', E=MS)]
        records[0]['local_timestamp'] = (MS+180000)*1000
        report = self.compare(run_input(self.work/'run', records), day='2024-01-01')
        self.assertEqual(list(report['revisions']), ['2023-12-31'])

    def test_global_mapper_reset_replays_the_frozen_input(self):
        # 非法事件時間會讓所有商品失效，重試後不可多寫先前的報價。
        tick = dict(c='8', E=MS)
        source = run_input(self.work/'run', [event(1,'ETHUSDT','ticker',tick), book(2,'BTCUSDT', E=-10**18),
                           event(3,'ETHUSDT','ticker',tick), book(4,'BTCUSDT')])
        report = self.compare(source, day='2024-01-01')
        self.assertEqual(report['warning_count'], 1)
        self.assertEqual(sum(report['rows'].values()), 3)

    def test_daily_names_match_at_both_sides_of_midnight(self):
        # 在零點兩側及早期年份維持既有平台的年份格式與微秒取整方式。
        for midnight in (0, MS*1000, -62135596800000000+86400000000):
            for delta in (-1, 0, 1):
                self.assertEqual(norm.replay_day(midnight+delta), utc(midnight+delta))

    def test_distinct_runs_share_trade_ids_and_empty_runs(self):
        # 空 run 也有完整輸入報告。相連 run 的同一成交版本只計一次。
        parent = self.work/'runs'
        manifest(parent/'a', 'binance', 0, capture_end_us_exclusive=MS*1000)
        data = dict(t=22, p='7', q='0.3', m=False, T=MS)
        for index in (2, 3):
            start = MS*1000+(index-2)*10000
            folder = parent/str(index)
            manifest(folder,'binance',2,started_us=start,capture_end_us_exclusive=start+10000,
                     config=dict(markets=['binance','binance-futures']))
            rows = [event(1,'BTCUSDT','trade',data,local=start+1),dict(book(2,'ETHUSDT'),local_timestamp=start+2)]
            (folder/'raw/1.jsonl').write_bytes(jsonl(rows))
        report = self.compare(parent)
        self.assertEqual(report['mapper_issues']['duplicate_trades'], 1)
        self.assertEqual([i['observed_raw_records'] for i in report['inputs']], [0, 2, 2])

    def test_multi_exchange_cli_forwards_binance_workers(self):
        # 驗證交易所並行 CLI 只向 Binance 子程序傳遞商品 worker 數。
        source, dest = self.work/'source', self.work/'output'
        run_input(source/'binance', [book(1, 'BTCUSDT'), book(2, 'ETHUSDT')])
        manifest(source/'bybit', 'bybit', 1)
        (source/'bybit/raw/1.jsonl').write_bytes(jsonl([trade('bybit', 1)]))
        cmd = [sys.executable, str(STAGE/'02_normalize_tardis.py'), '--exchange', 'binance', 'bybit',
               '--jobs', '2', '--binance-workers', '2', '--input', str(source), '--output', str(dest)]
        result = subprocess.run(cmd, capture_output=True, text=True, check=True)
        self.assertEqual({k: v['csv_rows'] for k,v in json.loads(result.stdout).items()}, dict(binance=2,bybit=1))
        self.assertEqual(json.loads((dest/'binance/normalization_report.json').read_bytes())['binance_workers'], 2)
