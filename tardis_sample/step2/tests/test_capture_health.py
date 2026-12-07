"""固定席位 Docker 探針的跨心跳、候選落盤、靜默與單側重啟驗收。"""
import importlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from common import atomic_json
from test_redundancy import config,event

health = importlib.import_module('01_collector.ops.ws_health')
probe = importlib.import_module('01_collector.runtime.network.capture_probe')


class CaptureHealthTests(unittest.TestCase):
    def setUp(self):
        # 真實巡檢狀態和指令都走磁碟；進程退出由測試替身攔截。
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        (self.root/'_state').mkdir()
        self.config = config()
        self.config['market_settings'] = {'binance-futures':dict(symbols=['BTCUSDT'],channels=['trade'])}
        for who in health.SLOTS:
            (self.root/'workers'/who).mkdir(parents=True)
        self.group, = health.feed_groups(self.config)
        self.feed, = self.group['feeds']
        self.name = health.key(self.feed)

    def state(self, who, now, seq, last, *, written=None, lines=None, samples=None, **feed_changes):
        # 每份心跳分別控制真實 WS 收訊、spool 進度和候選 session。
        value = dict(connected=True,subscribed=True,session=who,session_started_us=700_000_000,
                     received=seq,last_data_us=last*1_000_000,last_delivery=seq,probe=samples or [])
        value.update(feed_changes)
        status = dict(worker=who,started=1,updated=now,enqueued=seq,written=seq if written is None else written,
                      feeds={self.name:value},lines=lines or {},pid=11)
        atomic_json(self.root/'workers'/who/'health.json',status)
        return value

    def decision(self):
        # 讀取實際交付給 Capture 的持久控制決策。
        return json.loads((self.root/'_state/ws-health.json').read_bytes())

    def tick(self, now, slot='A'):
        # 使用 Compose healthcheck 的受控修復入口，沒有連線至外部服務。
        return health.check(self.root,self.config,slot,now,repair=True)

    def test_candidate_requires_common_durable_ids_then_promotes_only_a(self):
        # 持續兩次 B 領先才開候選。未落盤或錯 ID 不得升級，原 A/B 兩線繼續收訊。
        for i,now in enumerate((1000,1030,1060),1):
            self.state('A',now,7,800)
            self.state('B',now,i*10,now)
            self.tick(now)
            self.tick(now,'B')
        trial = self.decision()['trial']
        self.assertEqual((trial['action'],trial['worker']),('open','A'))
        def samples(start):
            # 與實際 worker 同一套身分採樣，兩邊的 delivery sequence 獨立。
            state = {}
            for n in range(3):
                raw = json.loads(event(number=n+8)['raw'])
                probe.sample(self.feed,raw,state,(1065+n)*1_000_000,start+n)
            return state['probe']
        a,b = samples(11),samples(41)
        candidate = dict(connected=True,subscribed=True,session='new',last_data_us=1067_000_000,probe=a)
        lines = {self.group['id']:dict(token=trial['token'],feeds={self.name:candidate})}
        self.state('A',1075,7,800,written=7,lines=lines)
        self.state('B',1075,44,1075,samples=b)
        self.tick(1075)
        self.assertEqual(self.decision()['trial']['action'],'open')
        self.state('A',1090,7,800,written=14,lines=lines)
        self.state('B',1090,45,1090,samples=b)
        self.tick(1090)
        promoted = self.decision()['trial']
        self.assertEqual((promoted['action'],promoted['new_session'],promoted['worker']),('promote','new','A'))
        self.state('A',1100,15,1100,lines={self.group['id']:{'completed':trial['token']}})
        self.state('B',1100,46,1100)
        self.tick(1100)
        self.assertEqual(self.decision()['last_result'],'promoted')
        self.assertIsNone(self.decision()['trial'])

    def test_quiet_or_spool_stall_never_restarts_both(self):
        # 兩邊同時安靜只告警；清算靜默不告警。磁碟卡住單獨回報，禁止用換線掩蓋。
        for now in (1000,1030,1060):
            for who in health.SLOTS:
                self.state(who,now,5,700)
            issues = self.tick(now)
            self.assertTrue(any('stale' in msg for msg in issues))
        self.assertFalse(self.decision().get('trial'))
        self.config['market_settings']['binance-futures']['channels'] = ['forceOrder']
        self.name = 'binance-futures/BTCUSDT/forceOrder'
        for who in health.SLOTS:
            self.state(who,1090,5,700)
        self.assertFalse(self.tick(1090))
        self.state('A',1110,12,700,written=5)
        self.state('B',1110,9,1110)
        self.assertTrue(any('spool stalled' in msg for msg in self.tick(1110)))
        self.assertFalse(self.decision().get('trial'))

    def test_stale_heartbeat_requests_only_local_slot_once(self):
        # 另一席須有持久進度；同一代程序只要求正常退出一次，兩邊失聯均不發重啟。
        with patch.object(health,'restart_own',return_value=True) as restart:
            self.state('A',800,3,800)
            for i,now in enumerate((1000,1030,1060)):
                self.state('B',now,10+i,now)
                self.tick(now,'B')
                self.tick(now,'A')
            self.assertEqual(restart.call_count,1)
            self.assertEqual(restart.call_args.args[0],'A')
            self.tick(1300,'B')
            self.assertEqual(restart.call_count,1)

    def test_covered_reconnect_preserves_deadline_across_sessions_and_recovers(self):
        # 短暫斷線由同來源 B 的落盤覆蓋；持續重握手不可洗掉寬限期，修復只開單線。
        with patch.object(health, 'restart_own') as restart:
            for who in health.SLOTS:
                self.state(who, 1000, 1, 1000)
            self.assertEqual(self.tick(1000), [])
            for seq, now in enumerate((1030, 1060, 1084, 1090), 2):
                self.state('A', now, 1, 1000, subscribed=False, session=f'try-{seq}')
                self.state('B', now, seq, now)
                if now >= 1084:
                    self.state('A', now, 1, 1000, session=f'try-{seq}', last_delivery=0, last_data_us=None)
                # 唯讀查詢不延長寬限，亦不能影響下一次 Docker 探針。
                if now == 1090:
                    self.assertTrue(health.check(self.root, self.config, 'A', now))
                issues = self.tick(now)
                self.assertEqual(bool(issues), now == 1090)
                self.assertEqual(self.decision()['samples']['A']['feeds'][self.name]['unconfirmed_since'], 1030)
                if now < 1090:
                    self.assertFalse(self.decision().get('trial'))
            self.assertEqual(self.decision()['trial']['worker'], 'A')
            self.assertIn('waiting for durable market data', issues[0])
            self.state('A', 1100, 5, 1100)
            self.state('B', 1100, 6, 1100)
            self.assertEqual(self.tick(1100), [])
            self.assertNotIn('unconfirmed_since', self.decision()['samples']['A']['feeds'][self.name])
            self.assertFalse(self.decision().get('trial'))
            restart.assert_not_called()

    def test_no_grace_without_same_feed_subscribed_recent_and_durable(self):
        # 對側同時斷線、只有入隊、久未收訊與整個來源缺席都必須立即揭露。
        self.state('A', 1000, 1, 1000)
        self.state('B', 1000, 8, 800)
        self.tick(1000)
        self.state('A', 1030, 1, 1000, connected=False)
        for changes in (dict(connected=False), dict(subscribed=False), dict(written=8), dict(last_data_us=800_000_000)):
            with self.subTest(changes=changes):
                self.state('B', 1030, 10, 1030, **changes)
                issues = health.check(self.root, self.config, 'A', 1030)
                self.assertTrue(any('disconnected' in msg for msg in issues))
        self.state('B', 1030, 10, 1030)
        path = self.root/'workers/A/health.json'
        state = json.loads(path.read_bytes())
        state['feeds'].clear()
        atomic_json(path, state)
        self.assertTrue(any('disconnected' in msg for msg in self.tick(1030)))
        self.assertFalse(self.decision().get('trial'))

    def test_pending_write_can_confirm_previous_packet_of_same_session(self):
        # 同席最新一筆仍在排隊時，可以用已落盤的前一筆。新 session 不繼承其收訊。
        for who in health.SLOTS:
            self.state(who, 1000, 10, 1000, written=8)
        self.tick(1000)
        self.state('A', 1030, 10, 1000, subscribed=False)
        self.state('B', 1030, 12, 1030, written=10)
        self.assertEqual(self.tick(1030), [])
        b = self.decision()['samples']['B']['feeds'][self.name]
        self.assertEqual((b['durable'], b['durable_us']), (10, 1000_000_000))
        self.state('A', 1040, 10, 1000, subscribed=False)
        self.state('B', 1040, 13, 1040, written=11, session='new')
        self.assertTrue(any('disconnected' in msg for msg in self.tick(1040)))

    def test_restart_requires_full_peer_coverage_even_with_cached_probe(self):
        # B 有整體進度，但另一個商品尚未落盤或換了 session 時，均不可重啟 A。
        self.config['market_settings']['binance-futures']['symbols'].append('ETHUSDT')
        other = self.name.replace('BTCUSDT', 'ETHUSDT')
        bpath = self.root/'workers/B/health.json'
        self.state('A', 800, 3, 800)
        with patch.object(health, 'restart_own', return_value=True) as restart:
            for seq, now in enumerate((1000, 1030, 1060), 10):
                self.state('B', now, seq, now)
                b = json.loads(bpath.read_bytes())
                b['feeds'][other] = dict(b['feeds'][self.name], last_delivery=seq+1, session=f'eth-{seq}')
                b['enqueued'] = seq+1
                atomic_json(bpath, b)
                self.tick(now, 'B')
                self.tick(now, 'A')
            restart.assert_not_called()
            self.state('B', 1090, 50, 1090)
            b = json.loads(bpath.read_bytes())
            b['feeds'][other] = dict(b['feeds'][self.name])
            atomic_json(bpath, b)
            self.tick(1090, 'B')
            b['feeds'][other]['session'] = 'just-reconnected'
            atomic_json(bpath, b)
            self.tick(1091, 'A')
            restart.assert_not_called()

    def test_other_slot_repair_preserves_previous_restart_generation(self):
        # B 的操作不能抹去 A 尚未完成的退出請求，兼容已寫在磁碟的舊單筆紀錄。
        for who in health.SLOTS:
            self.state(who, 1000, 1, 1000)
        self.tick(1000)
        plan = self.decision()
        plan['restart_generation'] = ['A', 1]
        atomic_json(self.root/'_state/ws-health.json', plan)
        with patch.object(health, 'restart_own', return_value=True) as restart:
            self.state('A', 1300, 2, 1300)
            self.tick(1300, 'B')
            self.assertEqual(restart.call_args.args[0], 'B')
            self.state('B', 1600, 3, 1600)
            self.tick(1600, 'A')
            self.assertEqual(restart.call_count, 1)
            self.assertEqual(self.decision()['last_result'], 'restart_unconfirmed')
