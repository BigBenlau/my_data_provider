"""固定 A/B 的候選線驗證；只在交接群組上採樣，寫盤游標另由巡檢程序核對。"""
import hashlib
import json

from .transport import adapter


def sample(feed, obj, state, received, delivery):
    # 每秒保留身分摘要最小的事件，兩個高流量副本在心跳不同步時仍可交叉核對。
    cls = adapter(feed['exchange'])
    try:
        _, data = cls.classify(feed,obj)
        cls.validate_event(data,feed['channel'],feed['symbol'])
        values = data.get(cls.batch_field) if cls.batch_field else None
        item = values[0] if isinstance(values,list) else values if cls.unwrap_single and isinstance(values,dict) else data
        ident, strong, marker, snapshot = cls.replica_identity(feed['channel'],item,obj)
        token = hashlib.blake2b(json.dumps(ident,separators=(',',':')).encode(),digest_size=12).hexdigest()
    except (ValueError,KeyError,IndexError,TypeError,AttributeError):
        return
    if snapshot:
        state.update(probe_snapshot=delivery,probe_join=0)
    if marker is not None:
        previous = state.get('probe_u')
        if snapshot:
            state['chain_ok'] = True
        elif feed['channel']=='books' and previous is not None:
            state['chain_ok'] = state.get('chain_ok',True) and marker['previous']==previous
            if state['chain_ok'] and marker['u']!=previous and not state.get('probe_join'):
                state['probe_join'] = delivery
        elif previous is not None and marker['u'] != previous:
            valid = marker['previous']==previous if marker['previous'] is not None else (marker['first'] or 0)<=previous+1
            state['chain_ok'] = state.get('chain_ok',True) and valid
        state['probe_u'] = marker['u']
    samples = state.setdefault('probe',[])
    bucket = received//1_000_000
    entry = [bucket,token,delivery,strong]
    if samples and samples[-1][0]==bucket:
        if token < samples[-1][1]:
            samples[-1] = entry
    else:
        samples.append(entry)
        del samples[:-90]


def apply_order(worker, trial):
    # 兩席都對同群組採樣；只有指定席位及舊 session 能打開或提升其候選線。
    worker.probe_group = trial.get('group') if trial.get('action') in ('open','promote') else None
    for gid,line in worker.lines.items():
        line.command(trial if worker.worker_id==trial.get('worker') and gid==worker.probe_group else {})
