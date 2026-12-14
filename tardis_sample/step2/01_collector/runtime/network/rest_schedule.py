"""同出口的持久化 REST／連線配額與請求租約；worker 換代不重置預算。"""
import json
import math
import time
import uuid
import asyncio
import threading
from ...storage.delivery import database
from ..redundancy import stable_json
from .transport import adapter
from .handshake import acquire


class Schedule:
    """由所有 worker 共用的排程；SQLite 交易只包配額計算，不包網路請求。"""
    def __init__(self, path, config, archive_id=None):
        # 保存配置上限，實際 exchangeInfo 只能降低允許量，不越過使用者預算。
        # 共用 SQLite 登記任務租約、用量視窗及路由結果，使兩個 worker 可協調派送。
        self.archive_id = archive_id
        self.config = config; self.db = database(path); self.lock = threading.RLock()
        self.gate = asyncio.Lock()
        self.epoch = time.time(); self.monotonic = time.monotonic()
        self.db.executescript('''
        CREATE TABLE IF NOT EXISTS usage(scope TEXT,at REAL,weight INTEGER,regular INTEGER);
        CREATE INDEX IF NOT EXISTS usage_scope ON usage(scope,at);
        CREATE TABLE IF NOT EXISTS cooldown(scope TEXT PRIMARY KEY,until REAL,used INTEGER DEFAULT 0);
        CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY,market TEXT,symbol TEXT,channel TEXT,
            due REAL,interval REAL,owner TEXT,lease REAL,request_id TEXT,priority INTEGER);
        CREATE TABLE IF NOT EXISTS limits(market TEXT PRIMARY KEY,capacity INTEGER,verified INTEGER,raw TEXT);
        CREATE TABLE IF NOT EXISTS routes(id TEXT,endpoint TEXT,good INTEGER,cooldown REAL,PRIMARY KEY(id,endpoint));
        CREATE TABLE IF NOT EXISTS rate_windows(market TEXT,kind TEXT,period INTEGER,capacity INTEGER,
            PRIMARY KEY(market,kind,period));
        CREATE TABLE IF NOT EXISTS startup(archive,id,market,symbol,due,lease DEFAULT 0,owner,request_id,success,
            PRIMARY KEY(archive,id)) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS progress(id TEXT PRIMARY KEY,last_success REAL);
        CREATE TABLE IF NOT EXISTS snapshot_health(id TEXT PRIMARY KEY,first REAL,requested REAL,success REAL,
             update_u INTEGER,started INTEGER,request_id TEXT,joined INTEGER,proof TEXT,error TEXT,urgent INTEGER);
        CREATE TABLE IF NOT EXISTS quote_check(id TEXT PRIMARY KEY,requested REAL,book TEXT);
        ''')
        # 每一連線的白名單只取自本批設定，跨版本仍共用持久租約及出口預算。
        self.db.execute('CREATE TEMP TABLE eligible(id TEXT PRIMARY KEY) WITHOUT ROWID')
        self.initialize()
        self.fresh = bool(archive_id and self.db.execute('SELECT 1 FROM startup WHERE id IN eligible AND archive=? LIMIT 1',(archive_id,)).fetchone())
        self.next_transfer = self.next_link_check = 0
        self.depth_markets = tuple(m for m,c in config['market_settings'].items()
                                   if any(ch.startswith('depth@') for ch in c['channels']))
        # 同一批次的訂閱固定，只有已登記 REST 任務時才需要 worker 領取租約。
        self.has_rest_jobs = self.db.execute('SELECT 1 FROM eligible LIMIT 1').fetchone() is not None

    async def call(self, method, *args, **kwargs):
        # 跨程序鎖競爭與磁碟同步不得阻塞行情收訊；同一連線仍序列化。
        # 將同步排程方法交給背景執行緒，等待者取得該方法的原始結果。
        # 先按到達順序在事件迴圈等候，不讓數十個握手佔滿執行緒池而卡住心跳和封段。
        async with self.gate:
            return await asyncio.to_thread(self.serial, method, args, kwargs)

    def serial(self, method, args, kwargs):
        # 背景工作可能在協程取消後完成；關閉也必須取得相同鎖。
        # 取到同一排程器的執行鎖後才呼叫方法，避免共用連線的交易互相穿插。
        with self.lock: return getattr(self, method)(*args, **kwargs)

    def now(self):
        # 程序內以單調時鐘推進，持久租約仍使用可跨程序解讀的 epoch。
        # 以程序啟動時的 epoch 加上單調時鐘經過秒數，作為租約和冷卻的時間基準。
        return self.epoch + time.monotonic() - self.monotonic

    def initialize(self):
        # 初次才建立任務；重新啟動或候選 worker 不新增同一商品的輪詢。
        # 按市場、商品及啟用的 REST 來源登記任務，既有租約與進度可繼續使用。
        with self.db:
            for market, settings in self.config['market_settings'].items():
                policy = adapter(market).rest_policy
                if not policy or not set(settings['channels']).intersection(policy.channels): continue
                cap = self.config['rest_weight_per_minute'].get(market, 1200)
                self.db.execute('INSERT OR IGNORE INTO limits VALUES(?,?,0,NULL)', (market, cap))
                self.add_job(market, '', policy.metadata_channel, policy.metadata_interval, 0)
                for index, symbol in enumerate(settings['symbols']):
                    for channel in policy.channels:
                        if channel in settings['channels']:
                            interval = self.interval(market, channel)
                            spread = 5 if channel == policy.snapshot else interval
                            phase = index / len(settings['symbols']) * spread
                            self.add_job(market, symbol, channel, interval, phase)

    def interval(self, market, channel):
        # 例行使用七成；期貨的 OI／快照再分配六成與四成，並向上取整。
        # 將目前商品數和每次請求成本交給市場策略，回傳能負擔的輪詢秒數。
        cap = self.db.execute('SELECT capacity FROM limits WHERE market=?', (market,)).fetchone()[0]
        return adapter(market).rest_policy.interval(self.config, market, channel, cap)

    def add_job(self, market, symbol, channel, interval, phase):
        # 啟動快照均勻展開；第一輪也標記 warming，不以 ACK 冒充來源完成。
        # 以市場、商品、頻道組成任務 ID，使用 phase 把首次到期時間錯開。
        name = '/'.join((market, symbol, channel))
        self.db.execute('INSERT OR IGNORE INTO eligible VALUES(?)',(name,))
        self.db.execute('INSERT OR IGNORE INTO jobs VALUES(?,?,?,?,?,?,NULL,0,NULL,0)',
                        (name, market, symbol, channel, self.now() + phase, interval))
        if channel == adapter(market).rest_policy.snapshot:
            self.db.execute('UPDATE jobs SET priority=1 WHERE id=? AND request_id IS NULL', (name,))

    def capacity(self, market):
        # 配額可由 exchangeInfo 更新，所有 worker 每次派送都讀最新值。
        # 從持久限額表取得該市場可用容量，供同一出口的各路請求共同使用。
        row = self.db.execute('SELECT capacity FROM limits WHERE market=?', (market,)).fetchone()
        return row[0] if row else 1200

    def available(self, scope, weight, cap, period, regular=False, regular_share=1):
        # 同時檢查本地滑動視窗及交易所回報；倒退時鐘採保守等待。
        now = self.now()
        self.db.execute('DELETE FROM usage WHERE scope=? AND at<?', (scope, now - period))
        remote = self.db.execute('SELECT until,used FROM cooldown WHERE scope=?', (scope,)).fetchone()
        if remote and remote[0] > now and remote[1] == -1: return False
        used = self.db.execute('SELECT coalesce(sum(weight),0) FROM usage WHERE scope=?', (scope,)).fetchone()[0]
        if remote and remote[0] > now: used = max(used, remote[1])
        # 把這次成本加到有效視窗已使用額度，比較結果決定能否派送。
        if used + weight > cap: return False
        if regular:
            regular_used = self.db.execute('SELECT coalesce(sum(weight),0) FROM usage WHERE scope=? AND regular=1', (scope,)).fetchone()[0]
            if regular_used + weight > cap * regular_share: return False
        self.db.execute('INSERT INTO usage VALUES(?,?,?,?)', (scope, now, weight, int(regular)))
        return True

    def telemetry(self):
        # 在背景執行緒讀取既有排程，status 只需開啟已發布的 JSON。
        from .handshake import budget
        plan = budget(self.db,self.config,self.now())
        rest = dict(self.db.execute('SELECT id,last_success FROM progress'))
        first = dict(self.db.execute('SELECT id,success FROM startup WHERE id IN eligible AND archive=?',(self.archive_id,)))
        for name,stamp in first.items():
            if stamp and stamp>rest.get(name,0):
                rest[name] = stamp
        details = {}
        for name,initial,requested,success,u,started,rid,joined,proof,error in self.db.execute(
                'SELECT id,first,requested,success,update_u,started,request_id,joined,proof,error FROM snapshot_health'):
            last = max(rest.get(name) or 0,success or 0) or None
            details[name] = dict(first_success=first.get(name) or initial,last_request=requested,
                                 last_success=last,last_update_id=u,request_started_us=started,
                                 request_id=rid,joined=joined,proof=json.loads(proof) if proof else None,error=error)
        return dict(quota=plan,rest=rest,snapshots=details)

    def diagnostic(self, market, listing=False):
        # 共用出口限流。額外查證每交易所每分鐘最多十二次，Upbit 查訂閱另計連線訊息。
        with self.db:
            self.db.execute('BEGIN IMMEDIATE')
            if listing:
                gate = self.db.execute("SELECT until FROM cooldown WHERE scope='ws-handshake'").fetchone()
                return (not gate or gate[0]<=self.now()) and self.available('list:upbit',1,1,1)
            family = self.config['family']
            if self.db.execute("SELECT 1 FROM startup WHERE archive='health:trades' AND id=? AND lease>?",
                               (market,self.now())).fetchone():
                return False
            if self.active_requests(self.now())>=self.config['redundancy']['rest_concurrency']:
                return False
            if not self.available('diagnostic:'+family,1,12,60):
                return False
            if adapter(market).rest_policy and not self.reserve(market,'recentTrades',False):
                return False
            token = uuid.uuid4().hex
            self.db.execute("INSERT OR REPLACE INTO startup(archive,id,market,symbol,lease,owner,request_id) "
                            "VALUES('health:trades',?,?,'GRT',?,'diagnostic',?)",(market,market,self.now()+20,token))
            return token

    def diagnostic_feedback(self, market, cooldown, headers, token):
        # 公開查詢也遵守交易所限流；沒有正式 REST 任務的交易所共用同一個診斷冷卻。
        with self.db:
            self.db.execute("DELETE FROM startup WHERE archive='health:trades' AND id=? AND request_id=?",(market,token))
            if adapter(market).rest_policy:
                self.rest_feedback(market,cooldown,headers,self.now())
            if cooldown:
                self.db.execute('INSERT INTO cooldown VALUES(?,?,-1) ON CONFLICT(scope) DO UPDATE SET '
                                'until=max(until,excluded.until),used=-1',
                                ('diagnostic:'+self.config['family'],self.now()+cooldown))

    def pause_ws(self,seconds):
        # 429 與主動錯峰共用同一出口閘門，較晚的冷卻期限優先。
        # 使用持久的下一次握手時刻，讓另一個 worker 也遵守同一冷卻時間。
        with self.db:
            self.ws_gate(self.now()+seconds)

    def ws_gate(self,until):
        # 呼叫端控制交易，讓取得握手名額與下一次允許時間一起提交。
        # 合併多個冷卻要求時保留較晚的截止時間，避免短等待覆寫長等待。
        self.db.execute('INSERT INTO cooldown(scope,until) VALUES(?,?) ON CONFLICT(scope) '
                        'DO UPDATE SET until=max(until,excluded.until)',('ws-handshake',until))

    def connection(self, market, priority=0):
        # 保留單次布林判定供非等待式檢查使用。
        return self.connection_delay(market,priority)==0

    def connection_delay(self, market, priority):
        # 正式收訊程序取得延遲後直接休眠，不重複輪詢共用資料庫。
        return acquire(self,market,priority)

    def prepare_fresh(self, archive_id):
        # 舊版只掃 jobs。新歸檔獨立暖機仍共用權重、冷卻、並行限制和請求租約。
        with self.db:
            self.db.execute('INSERT OR IGNORE INTO startup(archive,id,market,symbol,due) '
                            "SELECT ?,id,market,symbol,? FROM jobs WHERE id IN eligible AND channel='depthSnapshot'",
                            (archive_id,self.now()))

    def transfer_oi(self, now):
        # 原請求未完成時不改 owner，釋放後在下一次到期前交給新歸檔，不改輪詢間距。
        self.next_transfer = now+1
        with self.db:
            self.db.execute("UPDATE jobs SET lease=max(?,due)+5 WHERE id IN eligible AND channel='openInterest' "
                            "AND owner IS NULL AND due IS NOT NULL AND lease<=?",(now,now))

    def claim_snapshot(self, owner, ready, now):
        # 先有新線深度才拿獨立快照，過期租約可由同一歸檔的另一席接手。
        rows = self.db.execute('SELECT id,market,symbol FROM startup WHERE id IN eligible AND archive=? AND success IS NULL '
                               'AND due<=? AND lease<=? ORDER BY due,id',(self.archive_id,now,now))
        for name,market,symbol in rows:
            channel = 'depthSnapshot'
            if not ready or not ready(market,symbol,channel) or not self.reserve(market,channel,1):
                continue
            request = uuid.uuid4().hex
            self.db.execute('UPDATE startup SET owner=?,lease=?,request_id=? WHERE archive=? AND id=?',
                            (owner,now+self.config['rest_timeout']+15,request,self.archive_id,name))
            return dict(id=name,market=market,symbol=symbol,channel=channel,interval=None,request_id=request,warmup=True)

    def switch_permit(self, group):
        # 只在候選已達標時登記退役，避免兩席同時關掉同組現役線。
        with self.db:
            self.db.execute('BEGIN IMMEDIATE')
            now = self.now()
            return bool(self.db.execute('INSERT INTO cooldown(scope,until) VALUES(?,?) ON CONFLICT(scope) '
                                        'DO UPDATE SET until=excluded.until WHERE until<=?',
                                        ('retire:'+group,now+30,now)).rowcount)

    def claim(self, owner, ready=None):
        # 每次派送才扣權重；逾時租約保守重試，不退回已消耗預算。
        now = self.now()
        if self.fresh and now>=self.next_transfer:
            self.transfer_oi(now)
        warm = self.fresh and self.db.execute('SELECT 1 FROM startup WHERE id IN eligible AND archive=? AND success IS NULL '
                                              'AND due<=? AND lease<=? LIMIT 1',(self.archive_id,now,now)).fetchone()
        if not warm and not self.ready_jobs(now): return None
        # 回傳帶 owner 與請求識別的任務；取得租約後才可向交易所送出要求。
        self.db.execute('BEGIN IMMEDIATE')
        try:
            active = self.active_requests(now)
            if warm and active < self.config['redundancy']['rest_concurrency']:
                job = self.claim_snapshot(owner,ready,now)
                if job:
                    self.db.commit()
                    return job
            rows = [] if active >= self.config['redundancy']['rest_concurrency'] else self.ready_jobs(now)
            for name, market, symbol, channel, interval, priority in rows:
                if ready and not ready(market, symbol, channel): continue
                if not self.reserve(market, channel, priority): continue
                request = uuid.uuid4().hex
                self.db.execute('UPDATE jobs SET owner=?,lease=?,request_id=?,due=? WHERE id=?',
                                (owner, now + self.config['rest_timeout'] + 15, request, now, name))
                self.db.commit()
                return dict(id=name, market=market, symbol=symbol, channel=channel, interval=interval, request_id=request)
            self.db.commit(); return None
        except BaseException:
            self.db.rollback(); raise

    def retry_unlinked(self, now):
        # 快照成功後若持有者重啟，逾時仍無接合證據就重新排隊，不搶現役租約。
        if now<self.next_link_check or not self.depth_markets or self.db.in_transaction:
            return
        self.next_link_check = now+3
        markets = ','.join('?' for _ in self.depth_markets)
        condition = (f"market IN ({markets}) AND id IN eligible AND due IS NULL AND lease<=? "
                     "AND id IN (SELECT id FROM snapshot_health WHERE joined IS NOT 1 AND success<=?) AND id NOT IN (SELECT id FROM progress WHERE last_success>?)")
        args = (*self.depth_markets,now,now-20,now-20)
        if self.db.execute('SELECT 1 FROM jobs WHERE '+condition+' LIMIT 1',args).fetchone():
            with self.db:
                self.db.execute('UPDATE jobs SET priority=1,due=0 WHERE '+condition,args)

    def ready_jobs(self, now):
        # 各優先佇列都取一批，避免五百個等配額的快照擋住較輕的 OI。
        # 只考慮已到期且可再領取的工作，再交由 claim 核對來源是否就緒。
        self.retry_unlinked(now)
        rows = []
        if self.fresh:
            # 空閒租約把下一次 OI 留給新 A/B。舊程式只看 lease，若新側全部失聯可在寬限後接管。
            rows.extend(self.db.execute("SELECT id,market,symbol,channel,interval,priority FROM jobs WHERE "
                                        "id IN eligible AND channel='openInterest' AND due<=? AND lease>? AND owner IS NULL",(now,now)))
        for priority in (1, 0):
            rows.extend(self.db.execute('SELECT id,market,symbol,channel,interval,priority FROM jobs WHERE id IN eligible AND due<=? AND lease<=? AND priority=? ORDER BY due LIMIT 100', (now, now, priority)).fetchall())
        return rows

    def active_requests(self, now):
        # 診斷與採集共用既有的並行名額，交接時舊映像也會看見診斷租約。
        return self.db.execute('SELECT (SELECT count(*) FROM jobs WHERE lease>? AND owner IS NOT NULL)'
                               '+(SELECT count(*) FROM startup WHERE lease>?)',(now,now)).fetchone()[0]

    def claim_quote(self, owner, symbol, since):
        # 共享同商品的新鮮結果。專用租約不會被舊 worker 的快照或正常行情排程領走。
        now = self.now()
        with self.db:
            self.db.execute('BEGIN IMMEDIATE')
            cached = self.db.execute('SELECT requested,book FROM quote_check WHERE id=? AND requested>=?',
                                     (symbol,since)).fetchone()
            if cached and (cached[1]!='null' or now-cached[0]<10):
                return dict(at=cached[0],book=json.loads(cached[1]))
            leased = self.db.execute("SELECT 1 FROM startup WHERE archive='health:spot-book' AND id=? AND lease>?",
                                     (symbol,now)).fetchone()
            if (leased or self.active_requests(now)>=self.config['redundancy']['rest_concurrency']
                    or not self.reserve('binance','ticker/bookTicker',0)):
                return None
            token = uuid.uuid4().hex
            self.db.execute("INSERT OR REPLACE INTO startup(archive,id,market,symbol,lease,owner,request_id) "
                            "VALUES('health:spot-book',?,'binance',?,?,?,?)",
                            (symbol,symbol,now+self.config['rest_timeout']+15,owner,token))
            return dict(at=now,token=token)

    def finish_quote(self, symbol, claim, book, cooldown, headers):
        # 只發布仍屬本次的結果。控制探測永遠不建立行情記錄或正式 REST 收據。
        with self.db:
            self.rest_feedback('binance',cooldown,headers,self.now())
            owned = self.db.execute("DELETE FROM startup WHERE archive='health:spot-book' AND id=? AND request_id=?",
                                    (symbol,claim['token'])).rowcount
            if owned:
                self.db.execute('INSERT OR REPLACE INTO quote_check VALUES(?,?,?)',
                                (symbol,claim['at'],json.dumps(book)))
            return bool(owned)

    def reserve(self, market, channel, priority):
        # 所有限制視窗須一次通過；回滾失敗嘗試，避免部分扣額造成假壅塞。
        policy = adapter(market).rest_policy
        hold = self.db.execute('SELECT until FROM cooldown WHERE scope=?',('rest-hold:'+market,)).fetchone()
        if hold and hold[0]>self.now():
            return False
        cost = policy.cost(market, channel)
        self.db.execute('SAVEPOINT quota')
        if priority:
            used = self.db.execute('SELECT coalesce(sum(weight),0) FROM usage WHERE scope=? AND regular=0 AND at>=?',
                                   ('rest:' + market, self.now() - 60)).fetchone()[0]
            if used + cost > self.capacity(market) * (policy.snapshot_percent / 100):
                self.db.execute('RELEASE quota'); return False
        windows = [('rest:' + market, cost, self.capacity(market) * (policy.usable_percent / 100), 60)]
        for kind, period, capacity in self.db.execute('SELECT kind,period,capacity FROM rate_windows WHERE market=?', (market,)):
            windows.append((f'{market}:{kind}:{period}', cost if kind == policy.weight_kind else 1, capacity * (policy.usable_percent / 100), period))
        regular_share = policy.regular_percent / policy.usable_percent
        passed = all(self.available(scope, weight, cap, period, not priority, regular_share) for scope, weight, cap, period in windows)
        # 在同一次派送判斷中核對請求數和權重，任何一項超額都須延後。
        if not passed: self.db.execute('ROLLBACK TO quota')
        self.db.execute('RELEASE quota'); return passed

    def rest_feedback(self, market, cooldown, headers, now):
        # 採集和靜默探測的限流回應都作用於同一出口。
        if cooldown:
            self.db.executemany('INSERT INTO cooldown VALUES(?,?,-1) ON CONFLICT(scope) DO UPDATE SET '
                                'until=max(until,excluded.until),used=-1',
                                [(prefix+market,now+cooldown) for prefix in ('rest:','rest-hold:')])
        elif headers:
            value = {k.lower():v for k,v in headers.items()}.get(adapter(market).rest_policy.used_weight_header)
            if value is not None and str(value).isdigit():
                self.db.execute('INSERT INTO cooldown VALUES(?,?,?) ON CONFLICT(scope) DO UPDATE SET used=CASE '
                                'WHEN until=excluded.until THEN max(used,excluded.used) ELSE excluded.used END,'
                                'until=excluded.until WHERE used<>-1 OR until<=?',
                                ('rest:'+market,(int(now)//60+1)*60,int(value),now))

    def finish(self, owner, job, success, cooldown=0, headers=None):
        # 輪詢只排下一輪，不追趕重疊請求；過期 owner 不能釋放新租約。
        now = self.now(); market = job['market']
        with self.db:
            owned = self.db.execute('SELECT due FROM jobs WHERE id=? AND owner=? AND request_id=?',
                                    (job['id'], owner, job['request_id'])).fetchone()
            self.rest_feedback(market,cooldown,headers,now)
            # 過期租約的回應仍計入 IP 限流，但不得完成別人的新任務。
            if job.get('warmup'):
                self.db.execute('UPDATE startup SET owner=NULL, lease=0, due=?,success=? WHERE archive=? AND id=? '
                                'AND owner=? AND request_id=?',(now+max(5,cooldown),now if success else None,
                                self.archive_id,job['id'],owner,job['request_id']))
                return
            if not owned: return
            if success: self.db.execute('INSERT OR REPLACE INTO progress VALUES(?,?)', (job['id'], now))
            interval = job['interval'] if success else max(5, cooldown)
            due = None if interval is None else now + interval
            # 若租約期間又收到缺口，完成舊快照後仍需再派一次。
            if owned[0] == 0 and success:
                due = now
            lease = due+5 if self.fresh and job['channel']=='openInterest' and due is not None else 0
            self.db.execute('UPDATE jobs SET due=?,owner=NULL,lease=?,priority=CASE WHEN ? THEN 0 ELSE priority END '
                            'WHERE id=? AND owner=? AND request_id=?',
                            (due,lease, success and owned[0] != 0, job['id'], owner, job['request_id']))

    def metadata(self, market, data):
        # 封存交易所限額及商品清單；未上市商品明確拒絕，不用空資料冒充成功。
        # 根據交易所實際回應更新窗口限制，使後續領取任務套用新配額。
        policy = adapter(market).rest_policy
        cap, windows = policy.rate_limits(data, self.config['market_settings'][market]['symbols'],
                                         self.config['rest_weight_per_minute'].get(market, 1200))
        with self.db:
            # 完整回應另以原文壓縮保存，避免在 A/B 共用的 SQLite WAL 同步整個交易所數十 MB。
            symbols = set(self.config['market_settings'][market]['symbols'])
            selected = dict(rateLimits=data['rateLimits'],symbols=[s for s in data['symbols'] if s['symbol'] in symbols])
            self.db.execute('UPDATE limits SET capacity=?,verified=1,raw=? WHERE market=?', (cap, stable_json(selected), market))
            self.db.executemany('INSERT OR REPLACE INTO rate_windows VALUES(?,?,?,?)',
                                [(market, *window) for window in windows])
            for channel in policy.channels:
                self.db.execute('UPDATE jobs SET interval=? WHERE market=? AND channel=?', (self.interval(market, channel), market, channel))

    def snapshot_attempt(self, job, started):
        # 請求時間與最近成功時間分欄；以實際租約識別過期回應。
        with self.db:
            self.db.execute('INSERT INTO snapshot_health(id,requested,request_id) VALUES(?,?,?) '
                            'ON CONFLICT(id) DO UPDATE SET requested=excluded.requested,request_id=excluded.request_id '
                            'WHERE requested IS NULL OR requested<=excluded.requested',
                            (job['id'],started/1e6,job['request_id']))

    def snapshot_result(self, job, started, update=None, error=None):
        # 只記錄已持久化且有效的快照序號。錯誤不會刪除上次成功與接合證據。
        with self.db:
            args = (job['id'],job['request_id'])
            if error is not None:
                self.db.execute('UPDATE snapshot_health SET error=? WHERE id=? AND request_id=?',(error,*args))
            else:
                now = self.now()
                self.db.execute('UPDATE snapshot_health SET first=coalesce(first,?),success=?,started=?,update_u=?,'
                                'joined=NULL,proof=NULL,error=NULL WHERE id=? AND request_id=?',(now,now,started,update,*args))

    def snapshot_link(self, market, symbol, item, joined, evidence):
        # 只允許本次成功快照的使用者更新邊界。遲到的舊結果不得重派任務。
        name = '/'.join((market,symbol,'depthSnapshot'))
        proof = json.dumps(dict(snapshot=item,edge=evidence))
        with self.db:
            changed = self.db.execute('UPDATE snapshot_health SET joined=?,proof=? WHERE id=? AND started=? AND joined IS NULL',
                                      (joined,proof,name,item['started'])).rowcount
            if changed and not joined:
                self.db.execute('UPDATE jobs SET priority=1,due=0 WHERE id=?',(name,))

    def request_snapshot(self, market, symbol, observed_us=None):
        # 實時監察與正式核對共用一件排程任務，跨席近乎同時的要求合併。
        # 只調整對應商品的快照任務，正式深度資料仍獨立保存。
        policy = adapter(market).rest_policy
        if not policy: return
        with self.db:
            if observed_us is not None:
                name = '/'.join((market,symbol,policy.snapshot))
                changed = self.db.execute('INSERT INTO snapshot_health(id,urgent) VALUES(?,?) ON CONFLICT(id) '
                            'DO UPDATE SET urgent=excluded.urgent WHERE (urgent IS NULL OR urgent+1500000<excluded.urgent) '
                            'AND (requested IS NULL OR requested*1000000<excluded.urgent)',(name,observed_us)).rowcount
                if not changed:
                    return
            self.db.execute('UPDATE jobs SET due=0,priority=1 WHERE market=? AND symbol=? AND channel=?',
                            (market, symbol, policy.snapshot))

    def capacity_summary(self):
        # 可查詢實際生效週期，讓容量不足的降頻在唯一運行日誌中可見。
        # 依市場和來源彙整商品數、有效間隔及暖機進度，供分析配額有效容量。
        query = '''SELECT market,channel,max(interval),count(*) FROM jobs
            WHERE id IN eligible AND symbol<>'' GROUP BY market,channel'''
        result = []
        for market, channel, period, count in self.db.execute(query):
            remaining = self.db.execute('SELECT count(*) FROM jobs j LEFT JOIN progress p ON j.id=p.id WHERE j.id IN eligible AND market=? AND channel=? AND p.id IS NULL', (market, channel)).fetchone()[0]
            policy = adapter(market).rest_policy
            cost = policy.cost(market, channel)
            per_minute = int(self.capacity(market) * (policy.snapshot_percent / 100) // cost) if channel == policy.snapshot else None
            result.append(dict(market=market, channel=channel, interval=period, symbols=count,
                               capacity=self.capacity(market), warming_symbols=remaining,
                               initial_per_minute=per_minute, warming_budget_windows=math.ceil(remaining / per_minute) if per_minute else None))
        return result

    def endpoint(self, group, excluded=()):
        # 優先已驗證路由，失敗路由冷卻；不因重連自動跳到只有 ACK 的路由。
        # 先排除 worker 本機標記不可用的端點，合適路由全在冷卻時可延後握手。
        rows = {r[0]: r[1:] for r in self.db.execute('SELECT endpoint,good,cooldown FROM routes WHERE id=?', (group['id'],))}
        usable = [u for u in group['urls'] if u not in excluded and rows.get(u, (0, 0))[1] <= time.time()]
        if not usable: return None
        return max(usable, key=lambda u: rows.get(u, (0, 0))[0])

    def route_result(self, group, endpoint, success):
        # 只有匹配行情可以提高路由可信度；有資料後的偶發斷線不立即換端點。
        # 成功時保存可用性，失敗時登記冷卻截止時間，影響之後的路由選擇。
        with self.db:
            if success:
                self.db.execute('INSERT INTO routes VALUES(?,?,1,0) ON CONFLICT(id,endpoint) DO UPDATE SET good=1,cooldown=0', (group['id'], endpoint))
            else:
                self.db.execute('INSERT INTO routes VALUES(?,?,0,?) ON CONFLICT(id,endpoint) DO UPDATE SET good=0,cooldown=excluded.cooldown',
                                (group['id'], endpoint, time.time() + 60))

    def close(self):
        # 每個 worker 使用自己的連線，結束只關閉本地 handle。
        # 等進行中的排程操作離開臨界區後才釋放 SQLite 連線。
        with self.lock: self.db.close()
