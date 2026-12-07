"""同一出口共用的握手視窗。資料庫本身區分出口，調整上限不改變用量鍵。"""
from .transport import adapter

SHARES = (100,90,75,60)


def legacy_window(path, until):
    # 過渡期維持 150 次限制，所有舊席位退出後再等完整五分鐘。
    from ...storage.archive.reclaim import connect
    with connect(path,'rw') as db,db:
        db.execute("INSERT OR REPLACE INTO cooldown(scope,until) VALUES('legacy-handshakes',?)",(until,))


def limits(db, config, now):
    # 首次交接期間沿用舊版所有可見鍵，最後一個滑動視窗結束後才改用新策略。
    family = config['family']
    cls = adapter(config['markets'][0])
    row = db.execute("SELECT until FROM cooldown WHERE scope='legacy-handshakes'").fetchone()
    legacy = bool(row and row[0] > now)
    long, short = cls.handshake_limits
    caps = {300:min(long,config['redundancy'].get('ws_attempts_per_5min',long)),1:short}
    aliases = {300:{150},1:set()}
    for seconds,cap in cls.connection_limits:
        caps[seconds] = min(cap,caps[seconds])
        aliases[seconds].add(cap)
    if legacy:
        caps[300] = min(caps[300],150)
    for period,cap in caps.items():
        base = f'ws:{family}:{period}'
        yield period,cap,[base]+[f'{base}:{v}' for v in sorted(aliases[period]) if legacy]


def budget(db, config, now, priority=0):
    # 舊版同時寫入多個上限鍵，取最滿的視窗，不把同一次嘗試重複相加。
    gate = db.execute("SELECT until FROM cooldown WHERE scope='ws-handshake'").fetchone()
    until = max(now,gate[0]) if gate else now
    windows = {}
    for period,cap,scopes in limits(db,config,now):
        allowed = max(1,cap*SHARES[priority]//100) if period==300 else cap
        used = 0
        for scope in scopes:
            args = scope,now-period
            count = db.execute('SELECT count(*) FROM usage WHERE scope=? AND at>?',args).fetchone()[0]
            used = max(used,count)
            if count>=allowed:
                release = db.execute('SELECT at FROM usage WHERE scope=? AND at>? ORDER BY at LIMIT 1 OFFSET ?',
                                     (*args,count-allowed)).fetchone()[0]
                until = max(until,release+period)
        windows[period] = dict(used=used,limit=cap,available=max(0,cap-used),scopes=scopes)
    return dict(windows=windows,next_at=until,wait=max(0,until-now))


def acquire(schedule, market, priority):
    # 配額、429 及錯峰共用同一原子交易。額度不足時回傳下一次可嘗試的延遲。
    db = schedule.db
    with db:
        db.execute('BEGIN IMMEDIATE')
        now = schedule.now()
        plan = budget(db,schedule.config,now,priority)
        if plan['wait']:
            return plan['wait']
        for period,window in plan['windows'].items():
            for scope in window['scopes']:
                db.execute('DELETE FROM usage WHERE scope=? AND at<=?',(scope,now-period))
                db.execute('INSERT INTO usage VALUES(?,?,1,0)',(scope,now))
        spacing = adapter(market).connection_spacing
        if spacing:
            schedule.ws_gate(now+spacing)
        return 0
