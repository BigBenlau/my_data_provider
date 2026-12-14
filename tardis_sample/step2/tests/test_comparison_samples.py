"""第 03 階段缺檔與雙向差異抽樣回歸。"""
import csv
import gzip
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

STEP2 = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(STEP2))
from common import SCHEMAS

DAY = '2026-11-28'
START = 1795824000000000


class ComparisonSampleTests(unittest.TestCase):
    def setUp(self):
        # 每個案例都使用獨立檔案樹，同時驗證 gzip 與未壓縮輸入。
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.ours = self.root / 'ours'
        self.ref = self.root / 'ref'
        self.args = ['--ours', str(self.ours), '--tardis', str(self.ref)]

    def write(self, root, channel, records, symbol='BTC'):
        # 以實際對帳引擎所用的 schema 產生單商品、單日測試檔案。
        path = root / 'okex-swap' / channel / f'{DAY}_{symbol}.csv'
        path.parent.mkdir(parents=True, exist_ok=True)
        opener = open
        if root == self.ref:
            opener = gzip.open
            path = path.with_suffix('.csv.gz')
        with opener(path, 'wt', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=SCHEMAS[channel])
            writer.writeheader()
            for fields in records:
                writer.writerow(dict(exchange='okex-swap', symbol=symbol,
                                     local_timestamp=START, **{'timestamp': START, **fields}))

    def sample(self, channel, *args):
        # 走 CLI 入口，缺檔狀態、樣本及完整匯出均使用相同鍵與時間窗。
        command = [sys.executable, str(STEP2 / '03_compare/export_pair_differences.py'),
                   *self.args, '--market', 'okex-swap', '--channel', channel, '--date', DAY, '--symbol', 'BTC']
        return subprocess.run(command + list(args), text=True, capture_output=True, check=True).stdout

    def test_trade_sample_and_export(self):
        # 同 ID 內容不同、單側 ID、額外副本及 end 邊界必須分開。
        trade = dict(id='1', side='buy', price='1', amount='2')
        self.write(self.ours, 'trades', [trade, dict(trade, id='2')])
        self.write(self.ref, 'trades', [dict(trade, price='10'), *[dict(trade, id='2')]*2,
                                        dict(trade, id='3'), dict(trade, id='4', timestamp=START+1)])
        window = ['--end', str(START + 1)]
        diff = json.loads(self.sample('trades', '--sample', '1', *window))['differences']
        self.assertEqual(diff['ours']['id_content_mismatch']['examples'][0]['changed_fields'],
                         {'price': {'this': '1', 'peer': '10'}})
        ref = diff['tardis']
        self.assertEqual({reason: g['unmatched_rows'] for reason, g in ref.items()},
                         dict(id_content_mismatch=1, extra_copies=1, only_id=1))
        self.assertEqual(ref['only_id']['examples'][0]['id'], '3')
        output = self.root / 'diff.csv.gz'
        self.sample('trades', '--output', str(output), *window)
        with gzip.open(output, 'rt') as f:
            self.assertEqual(sum(int(row['unmatched_count']) for row in csv.DictReader(f)), 4)

    def test_event_candidates(self):
        # 同時戳有多種候選時不猜對應，沒有候選時也明確標示。
        self.write(self.ours, 'derivative_ticker', [dict(index_price='9'), dict(timestamp=START+1)])
        self.write(self.ref, 'derivative_ticker', [dict(index_price='10'), dict(index_price='11')])
        diff = json.loads(self.sample('derivative_ticker', '--sample', '2'))['differences']
        examples = diff['ours']['unmatched_event']['examples']
        self.assertEqual({e['peer'] for e in examples}, {'no_candidate', 'multiple_candidates'})
        peer = diff['tardis']['unmatched_event']['examples'][0]
        self.assertEqual(peer['peer'], 'same_timestamp_candidate')
        self.assertEqual(set(peer['changed_fields']), {'index_price'})

    def test_liquidation_requires_side_and_amount(self):
        # 缺少方向和數量的舊測試原文不能當作有效清算。
        self.write(self.ours,'trades',[])
        self.write(self.ref,'liquidations',[dict(price='9')])
        self.assertEqual(json.loads(self.sample('liquidations','--sample','2'))['assessment'],'invalid_input')

    def test_missing_local_scoped_to_known_instruments(self):
        # 共用參考樹中其他商品不能誤列為本地缺檔。
        self.write(self.ours, 'trades', [])
        self.write(self.ref, 'liquidations', [dict(price='9',side='sell',amount='1')])
        self.write(self.ref, 'liquidations', [], symbol='OTHER')
        sample = json.loads(self.sample('liquidations', '--sample', '2'))
        self.assertEqual(sample['missing_files'], ['ours'])
        self.assertEqual(sample['inputs']['tardis']['rows'], 1)
        self.assertEqual(sample['available_examples']['tardis'][0]['price'], '9')
        out = self.root / 'report'
        subprocess.run([sys.executable, str(STEP2 / '03_compare/03_compare_tardis.py'), *self.args,
                        '--start', str(START), '--end', str(START+1), '--output', str(out)],
                       check=True, capture_output=True)
        rows = json.loads((out / 'comparison.json').read_text())['results']
        self.assertEqual([(r['symbol'], r['assessment']) for r in rows],
                         [('BTC', 'missing_local'), ('BTC', 'missing_reference')])
