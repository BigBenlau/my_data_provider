"""用正式歸檔核對 Binance／OKX 深度告警。通報時間只選事件，接收時間只選原文。"""
import argparse
from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
from itertools import groupby
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import time

from common import LOG, STEP2_ROOT
from common.channel_archive import archive_db, read_catalog
from common.depth_links import fork_anchors, reachable_update
from common.legacy_archive import predecessor
from common.protocol import classify, decode
from common.raw_reader import continuous_snapshot
from ..lib.inventory import Source, family_of, read
from ..lib.sources import archived


CHANNELS = {'binance': 'depth@100ms', 'binance-futures': 'depth@0ms', 'okex':'books','okex-swap':'books'}


def utc_us(text):
    # 要求時區，避免將 server 本地時間誤當 UTC。
    try:
        stamp = datetime.fromisoformat(text.replace('Z', '+00:00'))
        if stamp.utcoffset() is None:
            raise ValueError('missing UTC offset')
        delta = stamp - datetime(1970, 1, 1, tzinfo=timezone.utc)
        return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f'invalid ISO timestamp with UTC offset: {text}') from exc


def utc_text(micros):
    # 接收時間與合併器登記事件的時間都以 UTC 顯示，並使用不同欄位。
    seconds, fraction = divmod(micros, 1_000_000)
    return datetime.fromtimestamp(seconds, timezone.utc).replace(microsecond=fraction).isoformat()


def arguments(commands):
    # 接收時窗必填。查詢個別原生 ID 時不必依賴運行中的 merge.sqlite。
    cmd = commands.add_parser('depth-gaps', help='在正式 Binance 歸檔逐商品複核深度告警')
    cmd.add_argument('--root', type=Path, default=Path('01_collector/output/raw/merged/binance'))
    cmd.add_argument('--receive-from', type=utc_us, required=True)
    cmd.add_argument('--receive-to', type=utc_us, required=True)
    cmd.add_argument('--reported-from', type=utc_us)
    cmd.add_argument('--reported-to', type=utc_us)
    cmd.add_argument('--symbols', nargs='+', help='Binance 預設 BTC、ETH，OKX 預設四個商品的現貨與永續')
    cmd.add_argument('--gap', action='append', nargs=3, metavar=('FEED', 'START_U', 'END_U'))
    cmd.add_argument('--all-reported', action='store_true', help='也複核工作庫中已解決的合併缺口')
    coverage = commands.add_parser('coverage', help='唯讀統計各商品及頻道的共同失效與單席降級通報')
    coverage.add_argument('--root', type=Path, default=Path('01_collector/output/raw/merged/binance'))
    coverage.add_argument('--from', dest='since', type=utc_us, required=True)
    coverage.add_argument('--to', dest='until', type=utc_us, required=True)
    coverage.add_argument('--symbols', nargs='+', help='只列所選商品，預設列出所有設定的商品')


def coverage_counts(args):
    # 每筆狀態通報按接收時間與原生路由歸戶；次數可以跨來源相加，但不能推算漏了幾筆。
    if args.since>=args.until:
        raise ValueError('--from must precede --to')
    root = args.root.resolve(strict=True)
    manifest = read(root/'manifest.json')
    markets = manifest['config']['market_settings']
    symbols = set(args.symbols or (s for m in markets.values() for s in m['symbols']))
    zero = dict(uncovered=0,degraded=0)
    totals = {s:zero.copy() for s in symbols}
    feeds = {}
    path = (root/'_state/merge.sqlite').as_uri()+'?mode=ro'
    with closing(sqlite3.connect(path,uri=True)) as db:
        for feed,details in db.execute('SELECT feed,details FROM coverage_changes WHERE received>=? AND received<?',
                                       (args.since,args.until)):
            _,symbol,_ = feed.split('/')
            if args.symbols and symbol not in symbols:
                continue
            label = json.loads(details).get('current')
            if label in zero:
                counts = feeds.setdefault(feed,zero.copy())
                counts[label] += 1
                totals.setdefault(symbol,zero.copy())[label] += 1
    return dict(run_id=manifest['run_id'],from_utc=utc_text(args.since),to_utc=utc_text(args.until),
                notices_by_symbol=dict(sorted(totals.items())),notices_by_feed=dict(sorted(feeds.items())))


def targets(root, args):
    # 事件登記時間只篩選工作庫紀錄。手動指定原生序號時不讀工作庫。
    if args.receive_from >= args.receive_to:
        raise ValueError('--receive-from must precede --receive-to')
    okx = family_of(read(root/'manifest.json'))=='okx'
    channels = {m:c for m,c in CHANNELS.items() if m.startswith('okex')==okx}
    if args.gap:
        if args.reported_from is not None or args.reported_to is not None or args.all_reported:
            raise ValueError('choose --gap or a report interval')
        found = []
        for feed, left, right in args.gap:
            market, symbol, channel = feed.split('/')
            start, end = int(left), int(right)
            if not symbol or channels.get(market) != channel or not (0<=start<2**63 and 0<=end<2**63 and (okx or start<end)):
                raise ValueError(f'invalid native depth interval: {feed} {left} {right}')
            found.append(dict(feed=feed, start_u=start, end_u=end))
        return sorted({r['feed'] for r in found}), found
    if args.reported_from is None or args.reported_to is None or args.reported_from >= args.reported_to:
        raise ValueError('provide --reported-from and --reported-to or use --gap')
    symbols = args.symbols or (['BTC','ETH','SOL','GRT'] if okx else ['BTCUSDT','ETHUSDT'])
    feeds = []
    for m,c in channels.items():
        for token in symbols:
            s = token
            if okx and '-' not in token:
                s += '-USDT'+('-SWAP' if m=='okex-swap' else '')
            if not okx or s.endswith('-SWAP')==(m=='okex-swap'):
                feeds.append(f'{m}/{s}/{c}')
    feeds = sorted(set(feeds))
    path = (root/'_state/merge.sqlite').as_uri() + '?mode=ro'
    where = '' if args.all_reported else ' AND resolved<>1'
    found = []
    with closing(sqlite3.connect(path, uri=True)) as db:
        db.execute('BEGIN')
        for feed in feeds:
            rows = db.execute("SELECT rowid,start_u,end_u,created,resolved FROM gaps WHERE worker='__merged__' "
                              f'AND feed=? AND created>=? AND created<?{where} ORDER BY created,rowid',
                              (feed, args.reported_from/1e6, args.reported_to/1e6))
            found.extend(dict(feed=feed, start_u=a, end_u=b, gap_id=i, reported_utc=utc_text(round(t*1e6)),
                              recorded_state=state) for i,a,b,t,state in rows)
    return feeds, found


def source_parts(root, run, after, high, days):
    # 一次讀取封段清單後釋放 catalog 讀交易。以 UTC 日檔或舊分卷收據篩選。
    with read_catalog(archive_db(root), run) as db:
        channel_layout = db.execute("SELECT 1 FROM sqlite_master WHERE name='parts' AND type='table'").fetchone()
        day = 'p.day' if channel_layout else 'substr(m.path,1,10)'
        join = ' LEFT JOIN parts p ON p.path=m.path' if channel_layout else ''
        query = (f'SELECT s.first,s.last,s.cleaned,m.rows,{day} FROM sources s LEFT JOIN members m ON '
                 f'm.source=s.name{join} WHERE s.first>? AND s.last<=? ORDER BY s.first')
        selected, edge = [], after
        for (first,last,cleaned), rows in groupby(db.execute(query, (after, high)), key=lambda r:r[:3]):
            members = list(rows)
            if (first != edge+1 or last < first or cleaned != 1 or any(row[4] is None for row in members)
                    or sum((row[3] or 0) for row in members) != last-first+1):
                raise ValueError(f'incomplete verified archive receipt at {run}/{first}')
            if any(days[0] <= row[4] <= days[1] for row in members):
                selected.append(first)
            edge = last
        if edge != high:
            raise ValueError(f'missing verified archive receipt at {run}/{edge+1}')
        return selected


def receive_parts(src, start, end, have_issues):
    # 在線只讀已驗證水位，舊版已結案歸檔則核對完整末序號，不把結案時間當作接收水位。
    manifest = src.manifest
    if manifest.get('continuous'):
        # 用查核當下最新的已發布序號，涵蓋較晚才歸檔、實際接收時間卻在窗內的版本。
        continuous_snapshot(src.root, manifest, None, None)
        if manifest['verified_receive_through_us'] < end:
            raise ValueError('requested receive window still has unmerged worker input')
        src.info['through_seq'] = manifest['sealed_through_seq']
    elif manifest.get('status') in ('stopped','complete') and type(manifest.get('raw_records')) is int:
        with read_catalog(archive_db(src.root), src.run) as db:
            high = db.execute('SELECT max(last) FROM sources WHERE cleaned=1').fetchone()[0]
        if not high or high != manifest['raw_records']:
            raise ValueError('stopped archive count differs from verified catalog')
        if manifest.get('ended_us') and (start >= manifest['ended_us'] or end > manifest['ended_us']):
            raise ValueError('receive interval extends beyond the stopped archive')
        src.info['through_seq'] = high
    else:
        raise ValueError('a continuous or finalized depth archive is required')
    if not have_issues:
        return []
    days = utc_text(start)[:10], utc_text(end-1)[:10]
    first, parts = 0, []
    prior = src.manifest.get('predecessor')
    if prior:
        first = min(src.high, prior['prefix'])
        old, _ = predecessor(src.root, prior)
        parts = source_parts(old, prior['run_id'], 0, first, days)
    return parts + source_parts(src.root, src.run, first, src.high, days)


def link(row, spot):
    # 核對 envelope 與原生路由、商品及整數序號。快照與控制訊息不提供增量更新邊。
    kind, data = classify(row, decode(row))
    if kind != 'data' or data.get('s') != row['symbol'] or data.get('e') != 'depthUpdate':
        raise ValueError(f'invalid native depth route at seq {row["seq"]}')
    first, last = data.get('U'), data.get('u')
    if type(first) is not int or type(last) is not int or not 0 <= first <= last < 2**63:
        raise ValueError(f'invalid U/u at seq {row["seq"]}')
    if spot:
        return last, first
    previous = data.get('pu')
    if type(previous) is not int or not 0 <= previous < last:
        raise ValueError(f'invalid pu at seq {row["seq"]}')
    return last, previous


def okx_edge(row, epochs, feed):
    # 原生 snapshot 只能提供端點。自環沒有進度，維護重設則另開世代，避免同號誤接。
    kind,data = classify(row,decode(row))
    if kind!='data' or data.get('action') not in ('snapshot','update') or len(data['data'])!=1:
        raise ValueError(f"invalid OKX books route at seq {row['seq']}")
    item = data['data'][0]
    u = int(item['seqId'])
    prev = None if data['action']=='snapshot' else int(item['prevSeqId'])
    if u<0 or prev is not None and prev<0:
        raise ValueError('invalid OKX sequence')
    if prev is not None and u<prev:
        epochs[feed] += 1
    return u,prev


def collect(db, src, parts, wanted, endpoints, start, end):
    # 每個被選的實體來源只解壓一次。只在暫存庫留下指定市場、商品、頻道的原生序號邊。
    # 只有本次查核用的暫存庫可省略日誌。任何讀取失敗都中止整份報告。
    db.executescript('PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA cache_size=-16384; '
                     'CREATE TABLE links(feed INTEGER,u INTEGER,native INTEGER,'
                     ' PRIMARY KEY(feed,u,native)) WITHOUT ROWID;')
    db.execute('CREATE TABLE okx_edges(feed,epoch,u,prev,PRIMARY KEY(feed,epoch,u,prev)) WITHOUT ROWID')
    counts,epochs,last_log = Counter(),Counter(),time.monotonic()
    for number, first in enumerate(parts, 1):
        with db, closing(archived(src, first, single=True)) as stream:
            for row in stream:
                received = row['local_timestamp']
                if row['kind'] != 'ws' or not start <= received < end:
                    continue
                route = row['exchange'], row['symbol'], row['channel']
                if route not in wanted:
                    continue
                feed = wanted[route]
                if route[2]=='books':
                    u,native = okx_edge(row,epochs,feed)
                    if native is not None and native<u:
                        db.execute('INSERT OR IGNORE INTO okx_edges VALUES(?,?,?,?)',(feed,epochs[feed],u,native))
                else:
                    u,native = link(row,route[0]=='binance')
                    db.execute('INSERT OR IGNORE INTO links VALUES(?,?,?)',(feed,u,native))
                counts[feed] += 1
                key = (feed,u)
                if key in endpoints and endpoints[key] is None:
                    origin = {k:row[k] for k in ('source_run_id','source_cohort_id','source_slot','source_session') if row.get(k)}
                    endpoints[key] = dict(seq=row['seq'], received_utc=utc_text(received), **origin)
                    if route[2]=='books':
                        endpoints[key].update(epoch=epochs[feed],previous=native)
                elif key in endpoints and route[2]=='books' and endpoints[key]['epoch']!=epochs[feed]:
                    endpoints[key]['ambiguous'] = True
                if key in endpoints and route[2]=='books' and native==u:
                    endpoints[key]['self_loop_seq'] = row['seq']
        if time.monotonic()-last_log >= 30:
            LOG.info('event=depth_gap_audit verified_segments=%d/%d depth_rows=%d', number, len(parts), sum(counts.values()))
            last_log = time.monotonic()
    db.execute('CREATE INDEX forward_links ON links(feed,native,u)')
    return counts


def okx_outcome(db,feed,issue,endpoints):
    # 維護重設可直接核對原生前序，跨世代或同號歧義不宣稱補齊。
    a,b = issue['start_u'],issue['end_u']
    start,end = endpoints[feed,a],endpoints[feed,b]
    result = dict(issue,start_record=start,end_record=end,intervening_links=0)
    if not start or not end:
        return dict(result,outcome='missing_endpoint')
    if start.get('ambiguous') or end.get('ambiguous'):
        return dict(result,outcome='ambiguous_epoch')
    if start['epoch']!=end['epoch']:
        reset = end['epoch']==start['epoch']+1 and end['previous']==a and b<a
        return dict(result,outcome='native_reset' if reset else 'different_epoch')
    if a==b:
        return dict(result,outcome='self_loop' if end.get('self_loop_seq') else 'not_connected_in_window')
    args = (feed,start['epoch'],a,b)
    where = ' FROM okx_edges WHERE feed=? AND epoch=? AND u>? AND u<=?'
    result['intervening_links'] = db.execute('SELECT count(*)'+where,args).fetchone()[0]
    edges = db.execute('SELECT u,prev,NULL'+where+' ORDER BY u',args)
    reached = reachable_update(a,b,edges)
    return dict(result,outcome='direct_chain' if reached==b else 'not_connected_in_window',furthest_direct_u=reached)


def outcome(db, feed, issue, endpoints):
    # 兩個端點都必須來自實際歸檔，分支另需共同前序與共同後繼。
    if issue['feed'].endswith('/books'):
        return okx_outcome(db,feed,issue,endpoints)
    start, end = issue['start_u'], issue['end_u']
    count = db.execute('SELECT count(*) FROM links WHERE feed=? AND u>? AND u<=?',(feed,start,end)).fetchone()[0]
    result = dict(issue, start_record=endpoints[feed,start], end_record=endpoints[feed,end], intervening_links=count)
    if result['start_record'] is None or result['end_record'] is None:
        return dict(result, outcome='missing_endpoint')
    spot = issue['feed'].startswith('binance/')
    fields = 'u,NULL,native' if spot else 'u,native,NULL'
    edges = db.execute(f'SELECT {fields} FROM links WHERE feed=? AND u>? AND u<=? ORDER BY u', (feed,start,end))
    reached = reachable_update(start, end, edges, spot=spot)
    if reached == end:
        return dict(result, outcome='direct_chain')
    if not spot:
        def adjacent(column, target, u):
            # 始終使用路由編號與有向原生序號索引；相同數字的其他商品不能作為證據。
            return (value for value, in db.execute(f'SELECT {target} FROM links WHERE feed=? AND {column}=?', (feed,u)))
        anchors = fork_anchors(start, end, lambda u:adjacent('u','native',u), lambda u:adjacent('native','u',u))
        if anchors:
            return dict(result, outcome='joined_fork', common_previous_u=anchors[0], common_next_u=anchors[1])
    return dict(result, outcome='not_connected_in_window', furthest_direct_u=reached)


def inspect(args, db):
    # 唯讀解析固定入口，正式歸檔與工作庫使用同一實體根。合併器時間不參與訂單簿判定。
    root = args.root.resolve(strict=True)
    manifest = read(root/'manifest.json')
    if family_of(manifest) not in ('binance','okx'):
        raise ValueError('a Binance or OKX archive root is required')
    feeds, issues = targets(root, args)
    index = {name:i for i,name in enumerate(feeds)}
    src = Source(root, manifest, {})
    parts = receive_parts(src, args.receive_from, args.receive_to, bool(issues))
    endpoints = {(index[row['feed']], row[key]):None for row in issues for key in ('start_u','end_u')}
    wanted = {tuple(row['feed'].split('/')):index[row['feed']] for row in issues}
    counts = collect(db, src, parts, wanted, endpoints, args.receive_from, args.receive_to)
    results = [outcome(db,index[row['feed']],row,endpoints) for row in issues]
    scanned = set(wanted.values())
    summaries = {name:dict(checked=0, raw_ws_rows=counts[i] if i in scanned else None, outcomes=Counter())
                 for name,i in index.items()}
    for row in results:
        summaries[row['feed']]['checked'] += 1
        summaries[row['feed']]['outcomes'][row['outcome']] += 1
    through = manifest.get('verified_receive_through_us')
    return dict(run_id=src.run, through_seq=src.high, verified_through_utc=utc_text(through) if through else None,
                receive_from=utc_text(args.receive_from), receive_to=utc_text(args.receive_to),
                reported_from=utc_text(args.reported_from) if args.reported_from is not None else None,
                reported_to=utc_text(args.reported_to) if args.reported_to is not None else None,
                segments_read=len(parts), feeds=summaries, gaps=results)


def run(args):
    # 暫存索引位在歷史工具輸出目錄；釋放後只將 JSON 結果寫到 stdout。
    folder = STEP2_ROOT/'raw_history/output'
    folder.mkdir(exist_ok=True)
    with TemporaryDirectory(dir=folder) as scratch, closing(sqlite3.connect(Path(scratch)/'links.sqlite')) as db:
        result = inspect(args, db)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0
