"""八組跨階段事故與反向案例，使用隔離的正式 SQLite、封段和 CLI 資料。"""
from contextlib import closing
from importlib import import_module
import json
from pathlib import Path
import tempfile
import unittest

from review import reproduce as cases

books = import_module('02_normalize_tardis.mappers.binance')


def change(a, b, extra=False):
    # 可加入不影響最佳價的次檔，驗證兩條分支比較整個受影響範圍。
    data = json.loads(cases.delta(a,b,1)['raw'])['data']
    if extra:
        data['b'].append(['98','12'])
    return data


class RefactorContracts(unittest.TestCase):
    def setUp(self):
        # 全部案例使用不存在的資料目錄。
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()

    def test_forks(self):
        # 一席或多席都須與無分岔對照完全匹配。
        result = cases.forks(self.root)
        for name in ('fork','fork_2'):
            self.assertEqual(result[name]['bid_amount'], ['100','110','130','150','170'])
            self.assertFalse(result[name]['issues'])
            self.assertEqual(result[name]['proof'], [(100,130)])
            self.assertEqual(result[name]['protection'], 1)
        self.assertEqual(result['vs_control'],dict(local=5,control=5,matched=5))

    def test_branch_order_and_snapshot_buffer(self):
        # 第一條已接合的鏈優先，兩種抵達順序在共同後繼匯合。
        snap = dict(lastUpdateId=100,bids=[['99','8']],asks=[['101','3']])
        for x,y in ((110,115),(115,110)):
            for buffered in (True,False):
                book = books.Book(cases.MARKET)
                if not buffered:
                    book.snapshot(snap,1,'ms')
                rows = [book.update(change(a,b),i,'ms') for i,(a,b) in enumerate(
                    [(99,100),(100,x),(100,y),(x,130),(y,130),(130,150)])]
                if buffered:
                    self.assertEqual(book.snapshot(snap,7,'ms')['bid_amount'],150)
                else:
                    self.assertEqual([row['bid_amount'] for row in rows if row], [100,x,130,150])
                self.assertEqual(book.last,150)

    def test_fork_conflict_below_best(self):
        # 一檔看似相同但次檔不同，必須重取快照才能繼續。
        engine = books.BookEngine(cases.MARKET)
        engine.begin(1)
        snap = dict(lastUpdateId=100,bids=[['99','8']],asks=[['101','3']])
        engine.snapshot(snap,1,'ms',1)
        for a,b in [(99,100),(100,110),(100,115),(110,130),(115,130)]:
            row = engine.update(change(a,b,b==115),2,'ms')
            if b>=115:
                self.assertIsNone(row)
        self.assertEqual(engine.issue,'branch_conflict')
        self.assertIsNone(engine.update(change(130,150),3,'ms'))
        engine.begin(2)
        engine.snapshot(dict(snap,lastUpdateId=150),4,'ms',2)
        self.assertEqual(engine.update(change(150,170),5,'ms')['bid_amount'],170)

    def test_lease(self):
        # 舊席位不會把新席獨有商品送進 REST worker。
        self.assertEqual(cases.lease(self.root),dict(claimed=None))

    def test_job_filter_precedes_limit_and_shared_charge(self):
        # 過百舊任務在合法任務前到期，查詢仍應找到唯一可領者。
        path = self.root/'quota.sqlite'
        with closing(cases.RestSchedule(path,cases.config(channel='openInterest'))) as a:
            with a.db:
                a.db.execute("UPDATE jobs SET due=CASE WHEN symbol='' THEN NULL ELSE 2 END")
                a.db.executemany("INSERT INTO jobs VALUES(?,?,'ETH','openInterest',1,1,NULL,0,NULL,0)",
                                 [(str(i),cases.MARKET) for i in range(150)])
            job = a.claim('old')
            self.assertEqual(job['symbol'], cases.SYMBOL)
            self.assertIsNone(a.claim('old'))
            self.assertEqual(a.db.execute('SELECT count(*) FROM usage').fetchone()[0],1)
            with a.db:
                a.db.execute('UPDATE jobs SET lease=0 WHERE id=?',(job['id'],))
            self.assertNotEqual(a.claim('new')['request_id'],job['request_id'])
            a.finish('old',job,True)
            self.assertEqual(a.db.execute('SELECT owner FROM jobs WHERE id=?',(job['id'],)).fetchone()[0],'new')
