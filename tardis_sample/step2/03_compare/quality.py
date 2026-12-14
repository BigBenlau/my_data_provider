"""分離業務分母、來源證據與嚴格驗收判定。"""
from common.contracts import digest, VERSION
from pathlib import Path


def fingerprint():
    # 將對帳、差異輸出與共用模組納入同一程式版本。
    root = Path(__file__).resolve().parent
    paths = [*root.glob('*.py'),*(root.parent/'common').glob('*.py')]
    return {str(p.relative_to(root.parent)):digest(p) for p in sorted(paths)}


def aggregate(results):
    # 以相同的分子除以雙側各自分母，成交 ID 與內容一致率獨立計算。
    totals = {}
    for row in results:
        key = row['exchange'],row['type']
        item = totals.setdefault(key,dict(exchange=key[0],type=key[1],reference=0,local=0,matched=0,
                                         provisional_pairs=0,invalid_pairs=0,missing_local=0,missing_reference=0,
                                         matching_content=0,unmatched_local=0,unmatched_reference=0))
        if row['assessment']=='invalid_input':
            item['invalid_pairs'] += 1
            continue
        if row['type']=='trades':
            matched = row['shared_trade_ids']
            a,b = matched+row['only_ours_ids'],matched+row['only_tardis_ids']
            item['matching_content'] += row['ids_with_matching_content']
        else:
            matched = row['exact_event_rows_matched']
            a,b = row['ours']['rows'],row['tardis']['rows']
        item['reference'] += b
        item['local'] += a
        item['matched'] += matched
        item['unmatched_local'] += a-matched
        item['unmatched_reference'] += b-matched
        item['missing_local'] += not row['ours']['exists']
        item['missing_reference'] += not row['tardis']['exists']
        item['provisional_pairs'] += bool(row['missing_reference_receive_dates'])
    for item in totals.values():
        item['coverage_status'] = 'partial_invalid_input' if item['invalid_pairs'] else 'assessed'
        for side in ('reference','local'):
            item[side+'_coverage'] = item['matched']/item[side] if item[side] else None
        if item['type']=='trades':
            item['id_agreement'] = item['reference_coverage']
            item['content_agreement'] = item['matching_content']/item['matched'] if item['matched'] else None
        else:
            item.pop('matching_content')
    return list(totals.values())


def quality(report, meta):
    # 嚴格驗收分開顯示處理、來源、映射、參考及實際可比範圍。
    pairs = report['results']
    eligible = [r for r in pairs if r['assessment'] in ('compared','empty_window')
                and not r.get('missing_reference_receive_dates')]
    return dict(processing='complete',upstream=meta.get('quality',{'status':'legacy_unverified'}),
                source_coverage=report['scope_basis'],invalid_pairs=report['invalid_pairs'],
                missing_reference=sum(r['assessment'] in ('missing_reference','missing_both') for r in pairs),
                provisional_pairs=sum(bool(r.get('missing_reference_receive_dates')) for r in pairs),
                comparable_pairs=len(eligible),total_pairs=len(pairs),
                acceptance='review_required' if strict_failures(report) else 'passed')


def strict_failures(report):
    # 只有完整可用的雙側證據才能通過嚴格驗收，合法的雙側空窗可接受。
    if not report['results'] or report['upstream']['status']!='complete':
        return True
    upstream = report['upstream']
    evidence = upstream.get('quality',{})
    if upstream.get('csv_integrity')!='receipts' or upstream.get('contract_version')!=VERSION:
        return True
    if evidence.get('configuration_evidence')!=['verified'] or evidence.get('accepted_scope')!='replayed_window':
        return True
    if any(v['status']!='compared' or v.get('strict_failed') for v in report.get('revisions',{}).values()):
        return True
    for row in report['results']:
        if row['assessment'] not in ('compared','empty_window') or row.get('missing_reference_receive_dates'):
            return True
        if any(row.get(k) for k in ('only_ours_ids','only_tardis_ids','unmatched_ours_rows','unmatched_tardis_rows')):
            return True
        if any(row[side].get('ids_with_conflicting_content') for side in ('ours','tardis')):
            return True
        if row.get('type')=='trades' and any(row[side].get('duplicate_identical_rows') for side in ('ours','tardis')):
            return True
        if row.get('shared_trade_ids')!=row.get('ids_with_matching_content'):
            return True
    return False
