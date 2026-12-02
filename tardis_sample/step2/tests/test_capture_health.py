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

    def state(self, who, now, seq, last, *, written=None, lines=None, samples=None):
        # 每份心跳分別控制真實 WS 收訊、spool 進度和候選 session。
        value = dict(connected=True,subscribed=True,session=who,session_started_us=700_000_000,
                     received=seq,last_data_us=last*1_000_000,last_delivery=seq,probe=samples or [])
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
