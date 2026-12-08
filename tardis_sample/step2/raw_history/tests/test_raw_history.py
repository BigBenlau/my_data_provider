"""驗收離線盤點、跨批交接、可攜收據及正式 02 重播。"""
from contextlib import closing
import gzip
import hashlib
from importlib import import_module
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]/'tests'))

from common.channel_archive import archive_db
from common.raw_reader import read_records
from test_channel_archive import DAY, MARKETS, capture, csv_bytes, merge, native, norm, old
from test_continuous_archive import MID, cohorts, previous, read, seal, trade
from test_pipeline_boundaries import book

inventory = import_module('raw_history.lib.inventory')
select = import_module('raw_history.lib.sources').select
build = import_module('raw_history.lib.output').build
summary = import_module('raw_history.lib.report').summarize


class HistoryTests(unittest.TestCase):
    def setUp(self):
        # 每例單獨建檔，不使用正在收集的原文或工作資料庫。
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.base = Path(temp.name).resolve()
        self.out = self.base/'history/binance'

    def plain(self, name, rows, family='binance', **changes):
        # 舊 supervisor 段以 gzip 儲存，原始序號不必按時間遞增。
        root = self.base/name/family
        (root/'raw').mkdir(parents=True)
        m = dict(schema_version=3, status='stopped', run_id=name, started_us=MID, ended_us=MID+100,
                 raw_records=len(rows), config=old.config(family))
        old.atomic_json(root/'manifest.json', dict(m, **changes))
        data = b''.join(json.dumps(dict(r, seq=i)).encode()+b'\n' for i,r in enumerate(rows, 1))
        (root/'raw/00001.jsonl.gz').write_bytes(gzip.compress(data))
        return root

    def test_overlap_full_interval_clock_regression_and_conflict(self):
        # 讀完整兩側，保留單側、同時間不同 ID、同 ID 不同價量、跨市場及接收時鐘倒退。
        left = self.plain('left', [trade(1,-1), trade(2,4), trade(3,9), trade(5,8)])
        right = self.plain('right', [trade(2,2,E=111), trade(1,3,p='22'), trade(2,4,market='binance'), trade(6,11)])
        with self.assertLogs('market-data', 'WARNING'):
            report = build(select([left.parent,right], 'binance'), self.out)
        rows = list(read_records(self.out))
        self.assertEqual([json.loads(r['raw'])['data']['t'] for r in rows], [1,2,1,2,3,5,6])
        self.assertEqual([r['seq'] for r in rows], list(range(1,8)))
        self.assertEqual([r['history_seq'] for r in rows], [1,1,2,3,3,4,4])
        self.assertEqual(rows[1]['raw'], trade(2,2,E=111)['raw'])
        self.assertEqual((rows[1]['source_run_id'], rows[1]['source_session'], rows[1]['local_timestamp']), ('right','s',MID+2))
        self.assertTrue(rows[2]['content_conflict'])
        self.assertEqual(rows[2]['history_previous_seq'], 1)
        self.assertEqual(report['counts']['cross_input_duplicates'], 1)
        self.assertEqual(report['boundaries'][0]['overlap_us'], 7)
        self.assertEqual(len(list((self.out/'archive').glob('*.jsonl.gz'))), 2)
        self.assertEqual(read(self.out/'_state/verified.json')['seq'], 7)
        self.assertEqual(read(self.out/'manifest.json')['dedup_rule_version'], 3)
        self.assertFalse((self.out/'_state/merge.sqlite').exists())
        self.assertEqual(report['inputs'][0]['clock_regressions'], 1)

    def test_real_mappers_all_families(self):
        # 五家可直接用 02 重播，與同一組原始交易逐檔比對，並測試第三代目錄可攜性。
        for family, market, channel, symbol in MARKETS:
            with self.subTest(family):
                rows = [native(family, market, channel, symbol, n, MID+n) for n in (1,2,3)]
                left = self.plain('a', rows[:2], family)
                right = self.plain('b', rows[1:], family, schema_version=2)
                reference = self.plain('reference', rows, family)
                target = self.out.parent/family
                report = build(select([left, right], family), target)
                self.assertEqual(report['counts']['duplicates'], 1)
                moved = self.base/'moved'/family
                shutil.copytree(target/'archive', moved/'archive')
                shutil.copy2(target/'manifest.json', moved)
                csv = self.base/'csv'/family
                actual = norm.replay(norm.mapper_for(family), moved, csv/'actual', batch_size=1)
                expected = norm.replay(norm.mapper_for(family), reference, csv/'expected')
                self.assertEqual(actual['recovery_warnings'], [])
                self.assertEqual(sum(actual['rows'].values()), 3)
                self.assertEqual(expected['rows'], actual['rows'])
                self.assertEqual(csv_bytes(csv/'expected'), csv_bytes(csv/'actual'))

    def test_verified_starting_point_and_references(self):
        # 真實 A/B 交接同時使用前綴和帶差異的引用。搬走兩個來源後仍可獨立還原。
        legacy, live = self.base/'first/binance', self.base/'merged/binance'
        cfg = old.config()
        capture.initialize_run(legacy, cfg)
        old.Schedule(legacy/'_state/schedule.sqlite', cfg).close()
        seal(legacy, 'A', [trade(1,-70000000)], DAY-60)
        seal(legacy, 'B', [], DAY-60)
        merge.merge_once(legacy)
        cohort = self.base/'second/binance'
        cohort.parent.mkdir()
        cohorts.attach(cohort, live, cfg)
        previous.register(live, legacy)
        seal(legacy, 'A', [trade(2,10)], first=2, stopped=True)
        seal(legacy, 'B', [], stopped=True)
        merge.merge_once(legacy, finalize=True)
        seal(cohort, 'A', [trade(2,5,E=55), trade(3,8)])
        seal(cohort, 'B', [trade(2,6)])
        merge.merge_once(live)
        runs = select([legacy,live], 'binance')
        self.assertEqual(len(runs), 1)
        self.assertIn('already_included', runs[0].info)
        seal(cohort, 'A', [trade(4,61000000)], DAY+120, first=3)
        seal(cohort, 'B', [], DAY+120, first=2)
        merge.merge_once(live)
        self.assertEqual(len(list(read_records(live))), 4)
        build(runs, self.out)
        with self.assertRaisesRegex(ValueError, 'worker cohort'):
            select([cohort], 'binance')
        legacy.rename(self.base/'past')
        live.rename(self.base/'elsewhere')
        rows = list(read_records(self.out))
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[1]['raw'], trade(2,5,E=55)['raw'])
        self.assertFalse(any('archive_ref' in r or 'raw_patch' in r for r in rows))

    def test_corrupt_input_never_published(self):
        # 半途損壞、跨批移錯目錄與錯誤筆數均不得發布成品，更不能覆寫舊資料。
        run = self.plain('one', [trade(1),trade(2)])
        build(select([run], 'binance'), self.out)
        with self.assertRaises(FileExistsError):
            build(select([run], 'binance'), self.out)
        with self.assertRaisesRegex(ValueError, 'duplicate'):
            select([run, run], 'binance')
        with self.assertRaisesRegex(ValueError, 'not bybit'):
            select([run], 'bybit')
        dest = self.base/'bad'
        gz = next((self.out/'archive').glob('*.gz'))
        gz.write_bytes(gz.read_bytes()[:-1])
        with self.assertRaisesRegex(ValueError, 'missing or short'):
            build(select([self.out], 'binance'), dest)
        self.assertFalse(dest.exists())
        self.assertFalse(list(self.base.glob('.history-*')))
        with closing(sqlite3.connect(archive_db(self.out))) as db, db:
            db.execute("UPDATE identity SET run='wrong'")
        with self.assertRaisesRegex(ValueError, 'run_id mismatch'):
            select([self.out], 'binance')
        wrong = self.plain('wrong', [trade(1)], raw_records=2)
        with self.assertRaisesRegex(ValueError, 'expected 2'):
            build(select([wrong], 'binance'), dest)
        self.assertFalse(dest.exists())

    def test_scan_and_preview(self):
        # 別名不重複列帳，失敗批次不阻礙其餘盤點，預覽不建立輸出。
        run = self.plain('good', [trade(1)])
        (self.base/'link').symlink_to(run, target_is_directory=True)
        missing = self.plain('missing', [trade(2)])
        (missing/'raw/00001.jsonl.gz').unlink()
        with self.assertLogs('market-data', 'WARNING'):
            results = inventory.scan(self.base, True)
        self.assertEqual(len(results), 2)
        good = next(r for r in results if r['result'] == 'verified')
        self.assertEqual(len(good['aliases']), 1)
        self.assertEqual(good['first_us'], MID)
        self.assertEqual(sum(r['result']=='unavailable' for r in results), 1)
        cli = Path(__file__).resolve().parents[1]
        preview = subprocess.check_output([sys.executable, str(cli), 'build', '--exchange', 'binance',
                                           '--input', str(run), '--output', str(self.out), '--dry-run'])
        self.assertEqual(json.loads(preview)['status'], 'preview')
        self.assertFalse(self.out.parent.exists())

    def test_spot_rest_and_weak(self):
        # 同次 REST 請求僅一次，獨立輪詢和無可靠 ID 的訊息不可丟失。
        spot = trade(7,0,market='binance')
        rest = dict(spot, exchange='binance-futures', kind='rest', channel='openInterest',
                    request_id='a',raw='{"symbol":"BTCUSDT","time":1,"openInterest":"0"}')
        a = self.plain('one', [spot,rest,old.event('ticker',local=MID+1)])
        b = self.plain('two', [trade(7,1,market='binance',E=999),rest,dict(rest,request_id='b'),
                              old.event('ticker',local=MID+1)])
        report = build(select([a,b], 'binance'), self.out)
        rows = list(read_records(self.out))
        self.assertEqual([r['request_id'] for r in rows if r['kind']=='rest'], ['a','b'])
        self.assertEqual(report['counts']['duplicates'], 2)
        self.assertEqual(len([r for r in rows if r.get('identity_unverified')]), 2)

    def test_channel_members_and_unfinalized_prefix(self):
        # 第一代一份原始序號交錯存入兩個分卷，須核對原段摘要，不能依頻道串接。
        rows = [trade(i,i) for i in (1,2,3)]
        src = self.plain('v1', rows, archive_layout_version=1, status='running')
        lines = gzip.decompress((src/'raw/00001.jsonl.gz').read_bytes()).splitlines(keepends=True)
        root = src/'archive'
        root.mkdir()
        with closing(sqlite3.connect(archive_db(src))) as db, db:
            db.executescript("""
                CREATE TABLE identity(run); INSERT INTO identity VALUES('v1');
                CREATE TABLE sources(name,first,last,digest,cleaned);
                CREATE TABLE members(source,path,start,size,rows,digest,compressed_digest);
                CREATE TABLE parts(day,path,bytes);
            """)
            db.execute("INSERT INTO sources VALUES('1.jsonl',1,3,?,1)", (hashlib.sha256(b''.join(lines)).hexdigest(),))
            for i in (0,1):
                data = b''.join(lines[i::2])
                z = gzip.compress(data)
                path = f'part{i}.jsonl.gz'
                (root/path).write_bytes(z)
                db.execute("INSERT INTO parts VALUES('2024-01-01',?,?)", (path,len(z)))
                db.execute("INSERT INTO members VALUES('1.jsonl',?,0,?,?,?,?)",
                           (path,len(z),len(lines[i::2]),hashlib.sha256(data).hexdigest(),hashlib.sha256(z).hexdigest()))
        with self.assertRaisesRegex(ValueError, 'verified-prefix'):
            select([src], 'binance')
        build(select([src], 'binance', True), self.out)
        self.assertEqual([r['raw'] for r in read_records(self.out)], [r['raw'] for r in rows])
        self.assertEqual(read(self.out/'history.json')['inputs'][0]['layout'], 'channel')
        with closing(sqlite3.connect(archive_db(src))) as db, db:
            db.execute("UPDATE sources SET digest='bad'")
        with self.assertRaisesRegex(ValueError, 'SHA-256'):
            build(select([src], 'binance', True), self.base/'mismatch')

    def test_legacy_and_partially_overlapping_batch(self):
        # 舊版頻道交錯分檔與新批只重疊一名成員，保留新增成員的原始批次下標。
        events = [native(*MARKETS[1], i, MID+i) for i in (1,2,3)]
        first = self.plain('legacy', events[:2], 'bybit', schema_version=1, raw_schema_version=1)
        (first/'raw/00001.jsonl.gz').unlink()
        for i in (1,2):
            (first/'raw'/f'{3-i}.jsonl').write_text(json.dumps(dict(events[i-1], seq=i))+'\n')
        batch = json.loads(events[1]['raw'])
        batch['data'].extend(json.loads(events[2]['raw'])['data'])
        second = self.plain('new', [dict(events[2], raw=json.dumps(batch))], 'bybit')
        report = build(select([first,second], 'bybit'), self.out)
        self.assertEqual(report['counts']['split_extra'], 1)
        self.assertEqual(report['counts']['cross_input_duplicates'], 1)
        rows = list(read_records(self.out))
        self.assertEqual(len(rows), 3)
        self.assertEqual((rows[-1]['batch_index'], rows[-1]['batch_size']), (1,2))
        dest = self.base/'again'
        build(select([self.out], 'bybit'), dest)
        self.assertEqual(list(read_records(dest))[-1]['batch_index'], 1)

    def test_gap_uses_one_02_parent_and_resets_state(self):
        # 兩批相隔多日。舊批的最新價不應成為新批產生衍生品狀態的起始值。
        left = self.plain('left', [old.event('ticker', local=MID),trade(1,1)])
        right = self.plain('right', [old.event('ticker',local=MID+86400_000_000),trade(2,86400_000_001)])
        report = build(select([right,left], 'binance'), self.out)
        self.assertEqual(len(report['periods']), 2)
        self.assertGreater(report['boundaries'][0]['separation_us'], 0)
        self.assertFalse((self.out/'manifest.json').exists())
        actual = norm.replay(norm.mapper_for('binance'), self.out, self.base/'normalized')
        self.assertEqual(actual['raw_records'], 4)
        self.assertEqual(sum(actual['rows'].values()), 4)
        self.assertEqual(actual['recovery_warnings'], [])

    def test_book_continues_across_nearby_inputs(self):
        # 同一訂單簿的快照、重疊的增量和只在第二批出現的增量，與一個完整 run 對帳。
        rows = [book(i,i,i==1) for i in (1,2,3)]
        first = self.plain('A', rows[:2], 'bybit')
        second = self.plain('B', rows[1:], 'bybit')
        direct = self.plain('one', rows, 'bybit')
        build(select([first,second], 'bybit'), self.out)
        actual = norm.replay(norm.mapper_for('bybit'), self.out, self.base/'actual')
        norm.replay(norm.mapper_for('bybit'), direct, self.base/'expected')
        self.assertEqual(actual['raw_records'], 3)
        self.assertTrue(sum(actual['rows'].values()))
        self.assertEqual(csv_bytes(self.base/'actual'),csv_bytes(self.base/'expected'))

    def test_server_scan_measures_edges_and_does_not_expose_payloads(self):
        # 模擬主機的固定入口、實體檔、兩代資料及有未收尾檔的 worker，盤點前後目錄不得改變。
        first = self.plain('first', [trade(1,-12),trade(2,7)])
        other = self.plain('second', [trade(2,3),trade(3,11)])
        live = self.base/'fresh-example/binance'
        build(select([other],'binance'), live)
        (self.base/'merged').mkdir()
        (self.base/'merged/binance').symlink_to('../fresh-example/binance')
        old.atomic_json(self.base/'.active-run.json', {'path':'second'})
        m = read(other/'manifest.json')
        old.atomic_json(other/'manifest.json', dict(m, archive_id=read(live/'manifest.json')['run_id']))
        seal(other, 'A', [trade(3,11)], stopped=True)
        (other/'workers/A/unfinished.jsonl.part').touch()
        files = {p:p.stat().st_mtime_ns for p in self.base.rglob('*')}
        report = summary(self.base, inventory.scan(self.base, sample=True))
        self.assertEqual(len(report['runs']), 3)
        self.assertEqual(report['boundaries'][0]['distance_us'], -4)
        self.assertEqual(report['boundaries'][0]['feed_distance_us']['binance-futures/BTCUSDT/trade'], -4)
        cohort = next(r for r in report['runs'] if r.get('layout')=='worker')
        self.assertEqual(Path(cohort['read_from']).resolve(), live)
        self.assertEqual(cohort['ready'], 1)
        self.assertEqual(cohort['workers']['A']['partial'], 1)
        self.assertNotIn('100.000001', json.dumps(report))
        self.assertEqual(files, {p:p.stat().st_mtime_ns for p in self.base.rglob('*')})
        self.assertEqual(list(read_records(first))[0]['seq'], 1)
