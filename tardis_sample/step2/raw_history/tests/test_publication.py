"""使用實際每日歸檔、正常 02 入口和持續追加收據驗證歷史發布。"""
import csv
from contextlib import closing
import gzip
import json
import sqlite3
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'tests'))
from test_channel_archive import DAY, capture, merge, norm, old
from test_continuous_archive import MID, cohorts, previous, read, seal, trade
from test_pipeline_boundaries import book
from test_audit import okx
from raw_history.lib.inventory import scan
from raw_history.lib.report import summarize
from raw_history.publish.archive import publish
from common.raw_reader import read_records


class PublicationTests(unittest.TestCase):
    def setUp(self):
        # 每例都建立獨立的實體資料根，測試不碰本機行情或 Docker。
        area = tempfile.TemporaryDirectory()
        self.addCleanup(area.cleanup)
        self.base = Path(area.name).resolve()

    def raw(self,name,family,rows,status='stopped',first=1):
        # 以舊 supervisor 格式建立可獨立追查的原始檔。
        root = self.base/name/family
        (root/'raw').mkdir(parents=True,exist_ok=True)
        cfg = old.config(family)
        for row in rows:
            market = cfg['market_settings'][row['exchange']]
            market['channels'] = sorted(set([*market['channels'],row['channel']]))
        old.atomic_json(root/'manifest.json',dict(run_id=name,schema_version=3,config=cfg,status=status,
                        raw_records=len(rows) if status=='stopped' else None,started_us=MID))
        data = b''.join(json.dumps(dict(r,seq=n)).encode()+b'\n' for n,r in enumerate(rows,first))
        (root/'raw'/f'{first:020d}.jsonl.gz').write_bytes(gzip.compress(data))
        return root

    def live(self,family,rows):
        # 現役入口和兩個席位使用 01 的正式寫入器，水位超過歷史窗口。
        cohort = self.base/'current'/family
        cohort.parent.mkdir(exist_ok=True)
        live = self.base/'merged'/family
        cohorts.attach(cohort,live,old.config(family))
        for seat in 'AB':
            seal(cohort,seat,rows,DAY+1200)
        merge.merge_once(live)
        return live,cohort

    def inventory(self):
        # 盤點含相對別名與已確認上限。重放期間沿用同一份清單。
        return summarize(self.base,scan(self.base,sample=True))

    def test_overlay_once_live_append_and_bad_identity(self):
        # 相同成交 E 有差異，重建後只有最早的一份。live 追加後從切點讀一次。
        self.raw('first','binance',[trade(1,-2),trade(2,-1)])
        live,cohort = self.live('binance',[trade(2,1,E=5),trade(3,2)])
        inventory = self.inventory()
        dest, view = publish(inventory,'binance')
        dest = Path(dest)
        self.assertEqual((view['counts']['written'],view['counts']['duplicates']), (3,1))
        self.assertEqual(view['cut']['seq'],2)
        self.assertEqual((live/'history').resolve(),dest.resolve())
        self.assertFalse((live/'history').readlink().is_absolute())
        # 同一 seq 沒有新行情時，合併器仍可單調推進接收時間水位。
        with closing(sqlite3.connect(live/'archive/catalog.sqlite')) as db,db:
            db.execute('UPDATE verified SET through_us=through_us+100 WHERE seq=2')
        self.assertEqual(publish(inventory,'binance')[1],view)
        self.assertEqual(len(self.inventory()['runs']),len(inventory['runs']))
        for seat in 'AB':
            seal(cohort,seat,[trade(4,1_300_000_000)],DAY+1400,first=3)
        merge.merge_once(live)
        report = norm.replay(norm.mapper_for('binance'),live,self.base/'csv')
        self.assertEqual((report['raw_records'],sum(report['rows'].values()),report['recovery_warnings']), (4,4,[]))
        self.assertEqual(report['inputs'][0]['history']['live_through_seq'],3)
        info = read(dest/'view.json')
        info['cut']['sha256'] = 'wrong'
        old.atomic_json(dest/'view.json',info)
        with self.assertRaisesRegex(ValueError,'cut receipt'):
            norm.replay(norm.mapper_for('binance'),live,self.base/'bad')

    def test_old_period_corrupt_raw_and_unpublished_live_failure(self):
        # 完整時間缺口分時段，不完整 gzip 不計入舊行情；現役摘要不符禁止發布。
        first = self.raw('first','binance',[trade(1,-1_300_000_000)],'storage_blocked')
        (first/'raw/00000000000000000002.jsonl.gz').write_bytes(b'broken')
        (first/'raw/open.jsonl.part').write_bytes(b'in flight')
        live,_ = self.live('binance',[trade(3)])
        inventory = self.inventory()
        dest, view = publish(inventory,'binance')
        self.assertEqual(len(view['periods']),2)
        self.assertEqual(view['gap_counts']['unreadable_segment'],1)
        self.assertEqual(view['gap_counts']['unsealed_files'],1)
        report = norm.replay(norm.mapper_for('binance'),live,self.base/'csv')
        self.assertEqual(len(report['inputs']),2)
        self.assertEqual(report['raw_records'],2)
        self.assertTrue((first/'raw/open.jsonl.part').exists())
        path = next((live/'archive').glob('*.gz'))
        path.write_bytes(path.read_bytes()[:-3])
        other = dict(inventory,created_utc='later')
        with self.assertRaises((ValueError,OSError,EOFError)):
            publish(other,'binance')
        self.assertEqual((live/'history').resolve(),Path(dest).resolve())

    def test_okx_aggregate_exact_partial_and_legacy_only(self):
        # 完整聚合以逐筆代替，只有部分同 ID 的原文保留證據，無逐筆覆蓋的舊交易仍可輸出。
        def row(channel,tid,amount,n=None):
            # 讓固定原文落在現役證據時間範圍。
            return dict(okx(channel,tid,amount,n),local_timestamp=MID+tid,session='s',generation=1)
        self.raw('old','okx',[row('trades',102,3,2),row('trades',105,7,2),row('trades',110,8,2)])
        live,_ = self.live('okx',[row('trades-all',101,1),row('trades-all',102,2),row('trades-all',104,4)])
        dest, view = publish(self.inventory(),'okx')
        self.assertEqual((view['counts']['okx_matched_legacy'],view['counts']['okx_unresolved_aggregates']),(1,1))
        source = Path(dest)/view['periods'][0]['path']
        self.assertEqual(sum(bool(r.get('history_trade_evidence')) for r in read_records(source)),1)
        report = norm.replay(norm.mapper_for('okx'),live,self.base/'csv')
        self.assertEqual(sum(report['rows'].values()),4)
        amounts = []
        for path in (self.base/'csv').glob('*/trades/*.csv'):
            with path.open() as handle:
                amounts.extend(float(r['amount']) for r in csv.DictReader(handle))
        self.assertEqual(sum(amounts),15)

    def test_storage_blocked_stale_count_preserves_all_sealed_rows(self):
        # 中斷批次的宣告筆數可能落後磁碟；保留每筆可核對的原文並回報差值。
        old_root = self.raw('interrupted','binance',[trade(1,-2),trade(2,-1)],'storage_blocked')
        manifest = read(old_root/'manifest.json')
        old.atomic_json(old_root/'manifest.json', dict(manifest,raw_records=1))
        self.live('binance',[trade(3,1)])
        dest, view = publish(self.inventory(),'binance')
        self.assertEqual(view['counts']['written'],3)
        with gzip.open(Path(dest)/'gaps.jsonl.gz','rt') as stream:
            mismatches = [r for r in map(json.loads,stream) if r['kind']=='declared_count_mismatch']
        self.assertEqual([(r['declared'],r['last_observed_seq']) for r in mismatches],[(1,2)])

    def test_books_warm_across_live_cut_at_normal_cli(self):
        # 切點前快照與切點後增量必須在同一本簿執行，兩個 CSV 的價量與順序可逐列核對。
        import subprocess
        live,cohort = self.live('bybit',[book(1,-1,True)])
        publish(self.inventory(),'bybit')
        for slot in 'AB':
            seal(cohort,slot,[book(2,1300,False)],DAY+1400,first=2)
        merge.merge_once(live)
        output = self.base/'csv'
        cli = Path(__file__).resolve().parents[2]/'02_normalize_tardis/02_normalize_tardis.py'
        subprocess.run([sys.executable,'-B',str(cli),'--input',str(live),'--exchange','bybit',
                        '--output',str(output)],check=True,capture_output=True)
        quotes = []
        for path in sorted(output.glob('bybit/quotes/*.csv')):
            with path.open() as handle:
                quotes.extend(csv.DictReader(handle))
        self.assertEqual([r['bid_amount'] for r in quotes],['1','2'])
        self.assertEqual(read(output/'normalization_report.json')['raw_records'],2)

    def test_recovered_worker_copy_and_independent_weak_event(self):
        # 同一次已封段交付在 archive 和搶救檔各一份，無原生 ID 仍可配對。另一席獨立收訊保留。
        weak = old.event('ticker',local=MID)
        live,cohort = self.live('binance',[weak])
        seal(cohort,'A',[weak],DAY+1200,stopped=True)
        dest, view = publish(self.inventory(),'binance')
        self.assertEqual((view['counts']['written'],view['counts']['verified_worker_copies']),(2,1))
        kept = list(read_records(Path(dest)/view['periods'][0]['path']))
        self.assertEqual({r['source_slot'] for r in kept},{'A','B'})

    def test_retired_uncatalogued_raw_and_no_self_import(self):
        # 舊合併器的未登記完整 raw 也有可能是唯一來源。原檔、現役目錄及其序號都保留。
        legacy = self.base/'first/binance'
        capture.initialize_run(legacy,old.config())
        for slot in 'AB':
            seal(legacy,slot,[trade(1)],DAY+60,stopped=True)
        merge.merge_once(legacy,finalize=True)
        orphan = legacy/'raw/00000000000000000002.jsonl.gz'
        orphan.parent.mkdir(exist_ok=True)
        orphan.write_bytes(gzip.compress(json.dumps(dict(trade(2,5),seq=2)).encode()+b'\n'))
        live,_ = self.live('binance',[trade(3,7)])
        report = self.inventory()
        dest, view = publish(report,'binance')
        self.assertEqual(view['counts']['written'],3)
        self.assertTrue(orphan.is_file())
        self.assertEqual(len(self.inventory()['runs']),len(report['runs']))
        self.assertTrue(any(r['layout']=='retired_raw' for r in read(Path(dest)/'coverage.json')['sources']))

    def test_handover_without_sufficient_live_time_is_retryable(self):
        # 活躍行情尚未越過舊來源的十分鐘窗口時，下次可用新的盤點再試。
        live,_ = self.live('binance',[trade(2,1)])
        self.raw('near-tail','binance',[trade(3,1_200_000_000)])
        with self.assertRaisesRegex(ValueError,'watermark'):
            publish(self.inventory(),'binance')
        self.assertFalse((live/'history').is_symlink())

    def test_binance_partial_predecessor_and_fresh_archive_after_move(self):
        # 第一代與 preserved 共用前綴和交接引用。弱身分的實體副本仍只能出現一次。
        legacy, preserved = self.base/'first/binance',self.base/'preserved/binance'
        config = old.config()
        capture.initialize_run(legacy,config)
        old.Schedule(legacy/'_state/schedule.sqlite',config).close()
        seal(legacy,'A',[trade(1)],DAY+60)
        seal(legacy,'B',[],DAY+60)
        merge.merge_once(legacy)
        second = self.base/'second/binance'
        second.parent.mkdir()
        cohorts.attach(second,preserved,config)
        previous.register(preserved,legacy)
        weak = old.event('ticker',local=MID+65_000_000)
        seal(legacy,'A',[weak,trade(2,70_000_000),trade(9,200_000_000)],DAY+220,first=2)
        seal(legacy,'B',[],DAY+220)
        merge.merge_once(legacy)
        for slot in 'AB':
            seal(second,slot,[trade(2,69_000_000,E=14),trade(4,80_000_000)],DAY+240)
        merge.merge_once(preserved)
        live,_ = self.live('binance',[trade(9,200_000_001),trade(5,210_000_000)])
        dest, view = publish(self.inventory(),'binance')
        rows = list(read_records(Path(dest)/view['periods'][0]['path']))
        self.assertEqual([r['raw'] for r in rows if r['channel']=='ticker'],[weak['raw']])
        self.assertGreaterEqual(view['counts']['verified_archive_copies'],1)
        self.assertFalse(any('archive_ref' in r or '_history_archive_origin' in r for r in rows))
        ids = [json.loads(r['raw'])['data']['t'] for r in rows if r['channel']=='trade']
        self.assertEqual(sorted(ids),[1,2,4,5,9])
        moved = self.base/'relocated'
        moved.mkdir()
        for name in ('history','merged','first','preserved','second','current'):
            (self.base/name).rename(moved/name)
        report = norm.replay(norm.mapper_for('binance'),moved/'merged/binance',self.base/'verify')
        self.assertEqual(report['raw_records'],len(rows))
