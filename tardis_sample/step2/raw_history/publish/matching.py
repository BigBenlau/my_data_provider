"""辨認共享實體交付，核對 OKX 舊聚合成交及逐筆成交，以原生鏈提供可追查的缺口證據。"""
from collections import Counter
from contextlib import closing
import hashlib
import json
from pathlib import Path

from common import LOG, dec, encode, utc
from common.source_coverage import DAY_US
from common.protocol import decode
from ..audit.check import configured
from ..audit.evidence import add_trade, compare, init_trades
from ..lib.combine import WINDOW_US, key


def detail_index(db, lanes):
    # 先讀固定前綴的逐筆成交，以原生 ID 辨認聚合。不能因接收時鐘倒退或成交晚到而提早結束。
    if not any(not configured(s.item) or any(n.endswith('/trades') for n in configured(s.item)) for s in lanes):
        return []
    inspected = []
    for lane in lanes:
        feeds = configured(lane.item)
        if feeds and not any(n.endswith('/trades-all') for n in feeds):
            continue
        LOG.info('event=okx_detail_index input=%s',lane.info['path'])
        with closing(lane.preliminary()) as rows:
            for count, (_,row) in enumerate(rows,1):
                if count%1_000_000==0:
                    db.commit()
                    LOG.info('event=okx_detail_progress input=%s rows=%s',lane.info['path'],count)
                if row['kind'] == 'event' or row['channel'] != 'trades-all':
                    continue
                obj = decode(row) if row['raw']!='pong' else {}
                for value in obj.get('data', []):
                    if value.get('instId') != row['symbol'] or obj.get('arg', {}).get('channel') != 'trades-all':
                        raise ValueError('OKX trade identity mismatch while indexing overlap')
                    add_trade(db, key(row), 'trades-all', value)
        inspected.append(lane.info['path'])
        db.commit()
    return inspected


class Policy:
    def __init__(self, db, lanes, incident):
        # 只有正在搶救的 worker 範圍需要保存交付索引，同一原生成員與其原歸檔可交叉核實。
        self.db, self.incident = db, incident
        self.originals = {(s.root,s.run): (s.start, s.end) for s in lanes if s.archive and not s.interleaved}
        self.origin_paths = {}
        self.slots = {(getattr(s,'item',{}).get('cohort_id',s.run),s.slot): (s.start,s.end) for s in lanes if s.slot}
        self.raw_overlaps = {s.run:s.info['receipt_overlap'] for s in lanes if s.info.get('receipt_overlap')}
        roots = {}
        for s in lanes:
            if s.run and not s.slot:
                roots.setdefault(s.run,set()).add(s.root)
        self.shared_runs = {run for run,paths in roots.items() if len(paths)>1}
        self.outcomes, self.examples, self.chains = Counter(), {}, {}
        self.activity, self.daily = {}, {}
        db.execute('CREATE TABLE daily(day,feed,n,first,last, PRIMARY KEY(day,feed)) WITHOUT ROWID')
        db.execute('CREATE TABLE deliveries(run,slot,seq,member,feed,digest, PRIMARY KEY(run,slot,seq,member,feed,digest)) WITHOUT ROWID')
        init_trades(db)
        db.execute('CREATE INDEX trade_clock ON trades(kind,feed,ts)')
        self.indexed = detail_index(db, lanes) if lanes[0].info['exchange'] == 'okx' else []

    def duplicate(self, event, lane, counts):
        # 未拆批的 A/B 原檔也按原成員索引定位。沒有確切來源或對手筆仍照常交給原生去重。
        row = event['record']
        origin = row.pop('_history_archive_origin', None)
        if origin:
            path, run, native_seq = origin
            if path not in self.origin_paths:
                self.origin_paths[path] = Path(path).resolve()
            lo, hi = self.originals.get((self.origin_paths[path],run),(1,0))
            if lo <= native_seq <= hi:
                counts['verified_archive_copies'] += 1
                return True
        run, slot, delivery = row.get('source_cohort_id',row.get('source_run_id')), row.get('source_slot'), row.get('delivery_sequence')
        bounds = self.slots.get((run,slot))
        overlap = self.raw_overlaps.get(lane.run)
        if not lane.slot and (lane.run in self.shared_runs or overlap and any(lo<=row['seq']<=hi for lo,hi in overlap)):
            basis = (row['raw'],row['local_timestamp'],row.get('source_session',row.get('session')),row.get('generation'))
            digest = hashlib.sha256(json.dumps(basis,separators=(',',':')).encode()).hexdigest()
            args = (lane.run,'formal',row['seq'],row.get('batch_index',0),key(row),digest)
            if not self.db.execute('INSERT OR IGNORE INTO deliveries VALUES(?,?,?,?,?,?)',args).rowcount:
                counts['verified_archive_copies'] += 1
                return True
        if bounds and type(delivery) is int and bounds[0] <= delivery <= bounds[1]:
            digest = event.get('digest') or hashlib.sha256(row['raw'].encode()).hexdigest()
            values = (run,slot,delivery,row.get('batch_index',0),key(row),digest)
            if not self.db.execute('INSERT OR IGNORE INTO deliveries VALUES(?,?,?,?,?,?)', values).rowcount:
                counts['verified_worker_copies'] += 1
                return True
        if row['channel'] == 'trades' and row['exchange'] in ('okex','okex-swap'):
            try:
                return self.old_trade(row, counts, lane)
            except (ValueError, KeyError, TypeError, AttributeError, IndexError) as exc:
                row['history_trade_evidence'] = 'invalid_legacy_trade'
                counts['okx_unresolved_aggregates'] += 1
                self.incident(dict(kind='invalid_legacy_trade',input=lane.info['path'],seq=row['seq'],detail=str(exc)))
        return False

    def old_trade(self, row, counts, lane):
        # 完全對應才省去聚合列。部分重疊或衝突保留原文作證據，避免 02 重複計算成交量。
        values = decode(row).get('data', [])
        if len(values) != 1:
            raise ValueError('cannot compare unsplit OKX aggregate')
        v, feed = values[0], key(row).rsplit('/',1)[0]
        tid, n = int(v['tradeId']), int(v.get('count') or 0)
        px, sz = dec(v['px']), dec(v['sz'])
        if (not 0<=n<=tid+1 or tid<0 or px<=0 or sz<=0 or v['side'] not in ('buy','sell') or
                v.get('instId')!=row['symbol']):
            raise ValueError('invalid OKX aggregate range, instrument or values')
        outcome = 'no_details_observed' if n else 'unknown_count'
        if self.indexed:
            outcome = compare(self.db,feed,tid,n,int(v['ts']),v['side'],encode(px),encode(sz),str(v.get('source','')))
        self.outcomes[feed, outcome] += 1
        self.examples.setdefault((feed,outcome),dict(input=lane.info['path'],seq=row['seq'],trade_id=tid,
                                 count=n,ts_ms=int(v['ts']),side=v['side'],price=str(v['px']),amount=str(v['sz'])))
        if outcome.startswith('matched_'):
            counts['okx_matched_legacy'] += 1
            return True
        if outcome == 'unknown_count' and self.indexed:
            hit = self.db.execute("SELECT 1 FROM trades WHERE kind='trades-all' AND feed=? AND (id=? OR ts=?) LIMIT 1",
                                  (feed,tid,int(v['ts']))).fetchone()
            if not hit:
                return False
        if outcome != 'no_details_observed' and self.indexed:
            row['history_trade_evidence'] = outcome
            counts['okx_unresolved_aggregates'] += 1
            self.incident(dict(kind='okx_trade_overlap', feed=feed, trade_id=tid, count=n, reason=outcome,
                               local_timestamp=row['local_timestamp'], source_seq=row['seq']))
        return False

    def kept(self, event, row, seq):
        # 前序不合只表示需覆核，另列來源與正式位置。每個 period 用自己的 seq。
        name, stamp = key(row), row['local_timestamp']
        day_key = stamp//DAY_US, name
        span = self.daily.get(day_key)
        if span is None:
            if len(self.daily)>=256:
                self.flush_days()
            self.daily[day_key] = [1,stamp,stamp]
        else:
            span[0] += 1
            span[1],span[2] = min(span[1],stamp),max(span[2],stamp)
        previous = self.activity.get(name)
        if previous is not None and stamp-previous > WINDOW_US:
            self.incident(dict(kind='observation_silence',period=self.period,feed=name,seq=seq,
                               start_us=previous,end_us=stamp,duration_us=stamp-previous))
        self.activity[name] = stamp if previous is None else max(previous,stamp)
        marker = event.get('marker')
        if not marker:
            return
        current = marker['u']
        prior = self.chains.get(name)
        if prior and current <= prior[0] and not marker['reset']:
            return
        if prior and not marker['reset'] and not event.get('snapshot'):
            link, first = marker['previous'], marker['first']
            if (link is not None and link != prior[0]) or (link is None and first is not None and first > prior[0]+1):
                self.incident(dict(kind='depth_chain_to_check', period=self.period, feed=name, seq=seq,
                                   previous_seq=prior[1], start_us=prior[2], end_us=row['local_timestamp'],
                                   previous_update=prior[0], native_previous=link, first_update=first, update=current))
        self.chains[name] = current, seq, row['local_timestamp']

    def flush_days(self):
        # 按接收日保存實際歸檔量，時間倒退仍歸屬原日；記憶體只保留少數未提交的日期與來源。
        self.db.executemany('INSERT INTO daily VALUES(?,?,?,?,?) ON CONFLICT(day,feed) DO UPDATE SET '
                            'n=n+excluded.n,first=min(first,excluded.first),last=max(last,excluded.last)',
                            ((*key,*span) for key,span in self.daily.items()))
        self.daily.clear()
        self.db.commit()

    def days(self):
        # 這是經撮合後的行情原文筆數。沒有觀察值的來源由當時的設定及缺口報告另外說明。
        self.flush_days()
        for day,feed,count,first,last in self.db.execute('SELECT * FROM daily ORDER BY day,feed'):
            yield dict(date=utc(day*DAY_US),feed=feed,rows=count,first_us=first,last_us=last)
