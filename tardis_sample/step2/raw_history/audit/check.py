"""按來源列出接收間隔及缺少的證據。分開比較第一代尾段、保留歸檔和已停收席位。"""
from contextlib import closing
from copy import deepcopy
from pathlib import Path

from common import LOG
from ..lib.inventory import READ_ERRORS
from .evidence import observe, trade_report
from .inputs import health_reports, prepare, rows, sections, targets


def configured(item):
    # 只依盤點當時各批商品與頻道，避免將事後新增的 GRT 算成當時漏收。
    return {f'{market}/{symbol}/{channel}' for market, cfg in item['market_settings'].items()
            for symbol in cfg['symbols'] for channel in cfg['channels']}


def changes(report, families):
    # 固定入口可能是別名。直接讀每一代 manifest 的配置，不用現有設定反推舊版。
    live = {}
    for row in report['runs']:
        family = row.get('exchange')
        fixed = str(Path(report['root'])/'merged'/str(family))
        if row.get('layout') == 'continuous' and fixed in (row['path'], *row.get('aliases', [])):
            live[family] = configured(row)
    for row in report['runs']:
        family = row.get('exchange')
        if family not in families or family not in live or row.get('layout') == 'worker':
            continue
        if not row.get('through_seq') and not row.get('raw_files'):
            continue
        before, after = configured(row), live[family]
        yield dict(path=row['path'],run_id=row.get('run_id'),exchange=family,count=len(before),shared=len(before & after),
                   started_us=row.get('started_us'),ended_us=row.get('ended_us'),includes_predecessor=bool(row.get('predecessor')),
                   new=sorted(after-before),old=sorted(before-after))


def issue(result, reason):
    # 限制報告大小，錯誤總數不截斷。遇到壞檔繼續檢查同批其他封段。
    result['issues'] += 1
    if len(result['examples']) < 12:
        result['examples'].append(str(reason).replace(str(Path.cwd())+'/', ''))


def scan_section(result, parts, src, slot, db, start, end, item):
    # 交易及統計皆以整段為單位，尾端 SHA 或 CRC 失敗時不採用該段的任何行情。
    section = dict(feeds={}, rows=0, checked=0)
    expected = start
    initial_issues = result['issues']
    for part in parts:
        first, ref = part
        if expected is not None and first != expected:
            issue(result, f'expected segment {expected}, found {first}')
        if expected != first:
            # 不將無法核對的相鄰檔案當成同一條更新鏈。
            for feed in section['feeds'].values():
                feed.pop('last_update', None)
        saved = deepcopy(section)
        try:
            with db, closing(rows(part, src, slot,item)) as stream:
                for row in stream:
                    observe(section, result['exchange'], row, db)
                    section['rows'] += 1
            section['checked'] += 1
            expected = first+section['rows']-saved['rows']
        except READ_ERRORS as exc:
            section = saved
            issue(result, f'part {first} ({getattr(ref, "name", ref)}): {exc}')
            expected = None
        if section['checked'] and section['checked'] % 1000 == 0:
            LOG.info('event=audit_progress path=%s segments=%d rows=%d', result['path'], section['checked'], section['rows'])
    if expected is not None and end is not None and expected-1 != end:
        issue(result, f'expected terminal sequence {end}, found {expected-1}')
    section['incomplete'] = result['issues'] != initial_issues
    section.update(first_seq=parts[0][0], last_seq=expected-1 if expected else None, selected=len(parts))
    return section


def inventory_section(edge):
    # 原盤點只有首尾封段，沒有逐筆的最大靜默與原生更新鏈。
    return dict(first_seq=edge['first'][0], last_seq=edge['last'][0],
                feeds={k: dict(first_us=a, last_us=b, messages=n) for k, (a,b,n) in edge['feeds'].items()})


def check_source(root, item, slot, limit, db):
    # 所有未正常結案的 raw 仍標為待核對，哪怕已抽查的 JSONL 都能解碼。
    name = item['path']+(f'/workers/{slot}' if slot else '')
    result = dict(path=name, run_id=item['run_id'], exchange=item['exchange'], layout=item.get('layout','unfinalized'),
                  status=item['status'], configured=sorted(configured(item)), issues=0, examples=[], sections={},
                  partial=item['workers'][slot]['partial'] if slot else item['partial'])
    if limit is None:
        if item.get('edges'):
            for label, edge in [('head',item['edges'][0]),('tail',item['edges'][-1])]:
                result['sections'][label] = inventory_section(edge)
        result['inventory_error'] = item.get('error')
        return result
    try:
        parts, start, end, src = prepare(root, item, slot)
        result.update(available=len(parts), expected_first=start, expected_last=end)
        if not parts:
            raise ValueError('no remaining parts in selected range')
        for label, chosen in sections(parts, limit):
            lo = None if label == 'tail' else start
            hi = None if label == 'head' else end
            result['sections'][label] = scan_section(result, chosen, src, slot, db, lo, hi,item)
    except READ_ERRORS as exc:
        issue(result, exc)
    return result


def side(row, label):
    # 沒有抽到的來源只標示未知，不視為確定中斷。
    parts = row['sections']
    return (parts.get(label) or parts.get('all', {})).get('feeds', {})


def compare_sides(left, right):
    # 時差為右側首筆減左側末筆；對照包含兩側配置、實際收訊與舊版專屬頻道。
    a, b = side(left, 'tail'), side(right, 'head')
    before, after = set(left['configured']), set(right['configured'])
    common = a.keys() & b.keys()
    distance = {key:b[key]['first_us']-a[key]['last_us'] for key in sorted(common)}
    return dict(exchange=left['exchange'], left=left['path'], right=right['path'],
                newly_configured=sorted(after-before), no_longer_configured=sorted(before-after),
                common_not_observed_both=sorted((before & after)-common),
                distance_us=min(v['first_us'] for v in b.values())-max(v['last_us'] for v in a.values()),
                feed_distance_us=distance, positive_intervals=sum(v > 0 for v in distance.values()),
                input_issues=left['issues']+right['issues'])


def pairs(items):
    # 相鄰歷史批由實際首筆排列。新獨立歸檔還要逐一對照所有舊側的有效尾段。
    for family in sorted({r['exchange'] for r in items}):
        available = [r for r in items if r['exchange']==family and side(r,'head') and side(r,'tail')]
        # 保留目錄及 A/B 是舊側的其他證據，不應將共享前綴和兩席當成依次獨立的批次。
        secondary = [r for r in available if r['layout']=='worker' or r.get('partial_inheritance')]
        available = [r for r in available if r not in secondary]
        available.sort(key=lambda r:min(v['first_us'] for v in side(r,'head').values()))
        for index, right in enumerate(available):
            lefts = available[index-1:index] if index else []
            if right['layout'] == 'continuous' and right.get('independent'):
                lefts.extend(secondary)
            for left in lefts:
                yield compare_sides(left, right)


def audit(report, families, limit, scope, db):
    # 舊版待读 raw 與停止的 worker 可單獨全讀，不必為 456 段重掃十多億筆正式歷史。
    runs = []
    for item, slot in targets(report, families):
        if (scope == 'workers' and not slot) or (scope == 'unfinalized' and item.get('layout')):
            continue
        part = check_source(Path(report['root']), item, slot, limit, db)
        prior = item.get('predecessor')
        part['independent'] = not prior
        part['partial_inheritance'] = bool(prior and prior['included_through'] < prior['available'])
        runs.append(part)
        if limit is not None:
            LOG.info('event=audit_input path=%s checked=%d issues=%d', part['path'],
                     sum(s.get('checked', 0) for s in part['sections'].values()), part['issues'])
    if not runs:
        raise ValueError('no inventory inputs matched')
    alerts = sum(f.get('chain_alerts',0) for r in runs for s in r['sections'].values() for f in s['feeds'].values())
    health = list(health_reports(report, families)) if limit is not None and scope == 'all' else []
    return dict(inventory_utc=report['created_utc'], scope=scope, segments_per_edge=limit, runs=runs,
                chain_alerts=alerts, settings=list(changes(report, families)), archive_health=health,
                mode='inventory' if limit is None else 'edges' if limit else 'full',
                issues=sum(r['issues'] for r in runs), boundaries=list(pairs(runs)), okx_trades=trade_report(db))
