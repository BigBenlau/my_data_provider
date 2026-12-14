"""從正式歸檔釘選已發布的歷史版本，接續同一 live run 在切點後的正式序號。"""
from contextlib import closing
import json
import os
from pathlib import Path

from common.channel_archive import archive_db, read_catalog
from common.raw_reader import continuous_snapshot


def descriptor(live, manifest):
    # 一次解析實體目錄；重播期間重新發布 history，不會混讀兩個歷史版本。
    root = (live/'history').resolve(strict=True)
    plan = json.loads((root/'view.json').read_bytes())
    family, run = manifest['config']['family'], manifest['run_id']
    if plan.get('version') != 1 or (plan['exchange'],plan['live_run_id']) != (family,run) or not plan['periods']:
        raise ValueError(f'{live}: published history identity mismatch')
    cut = plan['cut']
    with read_catalog(archive_db(live),run) as db:
        rec = db.execute('SELECT first,digest FROM sources WHERE last=? AND cleaned=1',(cut['seq'],)).fetchone()
        mark = db.execute('SELECT through_us FROM verified WHERE seq=?',(cut['seq'],)).fetchone()
    if rec != (cut['first'],cut['sha256']) or not mark or mark[0]<cut['through_us']:
        raise ValueError(f'{live}: published history cut receipt mismatch')
    return root, plan


def periods(root, plan):
    # 每個獨立時段都核對家族、身分、已驗證末端和接收界限，缺少內容不能跳回只讀現役。
    previous = None
    for item in plan['periods']:
        path = (root/item['path']).resolve(strict=True)
        if path.parent != root or previous is not None and item['first_us'] <= previous:
            raise ValueError(f'{path}: invalid history period order or path')
        m = json.loads((path/'manifest.json').read_bytes())
        if (m.get('run_id') != item['run_id'] or m['config']['family'] != plan['exchange'] or
                not m.get('history_snapshot') or m['status'] != 'stopped' or m['raw_records'] != item['records'] or
                (m['started_us'],m['ended_us']) != (item['first_us'],item['last_us'])):
            raise ValueError(f'{path}: history period identity mismatch')
        continuous_snapshot(path,m,None,None)
        if m['sealed_through_seq'] != item['records']:
            raise ValueError(f'{path}: history verification mismatch')
        m['archive_identity'] = 'verified_hot'
        previous = item['last_us']
        yield path,m


def history_runs(live, manifest):
    # 最後一個歷史時段及其後的即時封段共用 mapper；既有 live 正式 seq 保存在輸入報告。
    root, plan = descriptor(live,manifest)
    frozen = list(periods(root,plan))
    for path, m in frozen[:-1]:
        yield path,m
    path, prefix = frozen[-1]
    cut, high = plan['cut']['seq'], manifest['sealed_through_seq']
    if high<cut and manifest.get('requested_sequence') is not None:
        raise ValueError('pinned sequence precedes published history cut')
    upper = prefix['raw_records']+max(0, high-cut)
    tag = dict(path=os.path.relpath(path,live),path_base='live_archive',run_id=prefix['run_id'],
               records=prefix['raw_records'],cut=plan['cut'],live_through_seq=high,inventory_utc=plan['inventory_utc'],
               gap_report=os.path.relpath(root/'gaps.jsonl.gz',live),coverage_report=os.path.relpath(root/'coverage.json',live),
               gap_counts=plan['gap_counts'])
    # 讀早於切點的日期亦須納入歷史當時的商品；現役 manifest 另外保存以重播原始 tail。
    cfg = dict(prefix['config'])
    settings = {k:dict(v) for k,v in cfg.get('market_settings',{}).items()}
    for market, options in manifest['config'].get('market_settings',{}).items():
        prior = settings.get(market,{})
        settings[market] = {k:sorted(set(prior.get(k,[])) | set(options[k])) for k in ('symbols','channels')}
    cfg.update(market_settings=settings, markets=sorted(set(cfg['markets']) | set(manifest['config']['markets'])))
    combined = dict(manifest, started_us=prefix['started_us'], config=cfg, sealed_through_seq=upper,
                    verified_receive_through_us=max(manifest['verified_receive_through_us'],plan['cut']['through_us']),
                    history_view=tag, history_live_manifest=manifest)
    versions = [m.get('configuration_history',{}) for m in (prefix,manifest)]
    if all(v.get('cohorts') for v in versions):
        combined['configuration_history'] = dict(status='joined',versions=[v.get('sha256') for v in versions],
                                                 cohorts=[c for v in versions for c in v['cohorts']])
    if manifest['status']=='stopped':
        combined['raw_records'] = upper
    yield live,combined


def joined(reader):
    # 一次開一個段，跳過已收進歷史的整個 live 前綴。對 mapper 提供連續序號並保留兩側原始位置。
    view = reader.manifest['history_view']
    path = (reader.root/view['path']).resolve(strict=True)
    prefix = json.loads((path/'manifest.json').read_bytes())
    if prefix['run_id'] != view['run_id'] or prefix.get('raw_records') != view['records']:
        raise ValueError(f'{path}: history identity changed after planning')
    prefix.update(sealed_through_seq=view['records'],archive_identity='verified_hot')
    sides = [(path,prefix,0)]
    cut = view['cut']['seq']
    if view['live_through_seq'] > cut:
        sides.append((reader.root,dict(reader.manifest['history_live_manifest'], replay_after_seq=cut),view['records']-cut))
    for physical, manifest, offset in sides:
        child = type(reader)(physical,manifest,reader.db,reader.warnings,reader.reset,reader.recover,
                             reader.batch_size,reader.invalidate_source)
        with closing(child.records()) as records:
            previous = None
            for row in records:
                name, line, seq = child.at
                if previous != name:
                    display, previous = str(physical/'raw'/name), name
                reader.at = display, line, seq+offset
                if offset:
                    row = dict(row,seq=seq+offset,history_live_seq=seq)
                reader.expected = row['seq']+1
                yield row
        reader.unverified_raw_segments += child.unverified_raw_segments
