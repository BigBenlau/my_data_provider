"""即時核對已解碼深度的序號。只在疑似缺口時交換證據，不保留價量或建立訂單簿。"""
import asyncio
from collections import deque
import sqlite3
import time

from common import LOG
from common.depth_links import reachable_update
from ..state import publish, read
from .transport import key


def edge(feed, obj):
    # 唯一允許的倒退是 OKX 維護重設，仍須驗證其前序。快照本身不是更新邊。
    if feed['channel']=='books':
        data = obj['data'][0]
        last = int(data['seqId'])
        return last,int(data.get('prevSeqId',-1)),None,obj.get('action')=='snapshot'
    data = obj['data']
    prev = int(data['pu']) if feed['exchange']=='binance-futures' else None
    return int(data['u']),prev,int(data['U']),False


def covers(rows, issue, written):
    # 對方只能以本次附近已提交的完整序號鏈提出證據；單一較大的 u 不成立。
    low,high = issue['start'],issue['end']
    if low>=high:
        return False
    edges = [(u,p,f) for u,p,f,at,seq in rows if seq<=written and low<u<=high
             and abs(at-issue['at'])<=10_000_000 and (p is None or 0<=p<u)]
    return reachable_update(low,high,sorted(edges),spot=issue['spot'])==high


class DepthWatch:
    def __init__(self, worker):
        # 批次工作目錄只在異常時寫兩個小檔，一般行情只更新有上限的記憶體環。
        self.worker = worker
        self.rings,self.last,self.pending,self.snapshots = {},{},{},{}
        self.summary,self.questions,self.answers = {},{},{}
        self.changed = asyncio.Event()
        self.retry_at = {}
        self.slot = worker.worker_id
        self.path = worker.root/'_state'/f'depth-{self.slot}.json'
        self.other = self.path.with_name('depth-B.json' if self.slot=='A' else 'depth-A.json')

    def observe(self, group, feed, obj, state, at, seq):
        # 候選只做獨立測試，不讓其快照重置現役序號；接手後用首筆接續原有前序。
        name = key(feed)
        try:
            u,prev,first,snapshot = edge(feed,obj)
        except (ValueError,KeyError,TypeError,IndexError,OverflowError):
            LOG.warning('event=invalid_depth_marker feed=%s delivery=%s',name,seq)
            return
        if self.worker.stats.get(name) is not state:
            state['last_depth_u'] = u
            return
        rows = self.rings.get(name)
        if rows is None:
            rows = self.rings[name] = deque(maxlen=4096)
        before = self.last.get(name)
        if snapshot:
            rows.clear()
            state.update(depth_snapshot=seq,depth_join=0)
        elif before is not None:
            if first is not None and u<=before:
                return
            broken = prev!=before if prev is not None else first>before+1
            if broken:
                state.update(depth_join=0,depth_snapshot=0)
            if broken:
                # 等待對席期間再斷鏈，擴大查證範圍但不重置等候期限。
                pending = self.pending.get(name)
                origin = pending[2] if pending else {}
                issue = dict(start=origin.get('start',before),end=u,spot=prev is None,at=at,
                             since=origin.get('since',at),delivery=seq,session=state['session'])
                self.pending[name] = group['id'],feed,issue
                self.questions[name] = issue
                if self.summary.get(name,{}).get('status')!='unconfirmed':
                    self.summary[name] = dict(issue,status='checking')
                self.changed.set()
                LOG.warning('event=depth_break slot=%s feed=%s evidence=%s',self.slot,name,issue)
            if first is None and u<before:
                rows.clear()
            if not broken and u!=before and state.get('depth_snapshot') and not state.get('depth_join'):
                state['depth_join'] = seq
        self.last[name] = state['last_depth_u'] = u
        if not snapshot:
            rows.append((u,prev,first,at,seq))

    def snapshot(self, market, symbol, update, started, delivery):
        # 只核對快照序號與後續已寫入增量的邊界，不檢查買賣盤。
        channel = 'depth@100ms' if market=='binance' else 'depth@0ms'
        name = '/'.join((market,symbol,channel))
        self.snapshots[name] = dict(update=update,started=started,delivery=delivery,
                                    owner=self.worker.owner,generation=self.worker.generation)
        self.changed.set()

    def promoted(self, states):
        # OKX 候選已驗明全量及後續增量。跨快照不借用舊序號鏈來證明新一代。
        for name,raw in states.items():
            if name.endswith('/books') and raw.get('probe_join') and raw.get('probe_u') is not None:
                raw.update(depth_snapshot=raw['probe_snapshot'],depth_join=raw['probe_join'])
                self.rings.pop(name,None)
                self.last[name] = raw['probe_u']

    def update_recovery(self, snapshots):
        # 恢復只能解除當下的交接阻塞；正式合併的歷史缺口仍須獨立核對。
        for name,issue in self.summary.items():
            if issue['status']!='unconfirmed' or name in self.pending:
                continue
            raw = self.worker.stats[name]
            if name.endswith('/books'):
                seq = raw.get('depth_join',0)
                if not issue['delivery']<raw.get('depth_snapshot',0)<seq<=self.worker.spool.written:
                    continue
                proof = dict(session=raw['session'],snapshot=raw['depth_snapshot'],delivery=seq)
            else:
                result = snapshots.get(name.rsplit('/',1)[0]+'/depthSnapshot',{})
                proof = result.get('proof') or {}
                snapshot = proof.get('snapshot',{})
                if (not result.get('joined') or not proof.get('edge')
                        or snapshot.get('update',0)<issue['end'] or snapshot.get('started',0)<issue['at']):
                    continue
            issue.update(status='recovered',recovery=proof,recovered_us=time.time_ns()//1000)
            LOG.info('event=depth_recovered feed=%s slot=%s evidence=%s',name,self.slot,issue)
            market,symbol,channel = name.split('/')
            self.worker.event(dict(exchange=market,symbol=symbol,channel=channel),'depth_recovered',**issue)

    async def check_snapshots(self, now):
        # 快照可由任一席領取。第一筆可用增量必須跨過邊界，過期或無法接合則重派。
        for name,item in list(self.snapshots.items()):
            anchor,started = item['update'],item['started']
            spot = name.startswith('binance/')
            evidence = next(((u,p,f,s) for u,p,f,at,s in self.rings.get(name,())
                             if at>=started and s<=self.worker.spool.written and u>=anchor+int(spot)),None)
            if not evidence and now-started/1e6<15:
                continue
            joined = False
            if evidence:
                u,prev,first,seq = evidence
                joined = first<=anchor+1 if spot else (first<=anchor or prev==anchor)
            market,symbol,_ = name.split('/')
            await self.worker.schedule.call('snapshot_link',market,symbol,item,joined,evidence)
            if self.snapshots.get(name) is item:
                del self.snapshots[name]
            if not joined:
                LOG.warning('event=snapshot_boundary_unconfirmed feed=%s anchor=%s evidence=%s',name,anchor,evidence)

    async def resolve(self, name, data, covered):
        # 已有另一席接通仍修復異常線。共同缺口立即提升優先級並請求快照。
        group,feed,issue = data
        line = self.worker.lines[group]
        if not covered:
            line.emergency_until = time.time()+30
            line.priority_changed.set()
            if feed['channel']!='books':
                await self.worker.schedule.call('request_snapshot',feed['exchange'],feed['symbol'],issue['at'])
        line.suspect(issue['session'],depth=True)
        result = dict(issue,status='peer_covered' if covered else 'unconfirmed',checked_us=time.time_ns()//1000)
        # 單席的新缺口可由對席證明，但不能清除較早尚待新快照的共同缺口。
        if not covered or self.summary[name]['status']!='unconfirmed':
            self.summary[name] = result
        (LOG.warning if covered else LOG.error)('event=depth_recovery feed=%s slot=%s evidence=%s',name,self.slot,result)
        self.worker.event(feed,'depth_recovery',**result)
        if self.pending.get(name) is data:
            del self.pending[name]

    def peer_proof(self):
        # 對席檔案遺失或失真等同沒有接通證明，仍須執行本席逾時及補快照處理。
        try:
            peer = read(self.other)
            if not isinstance(peer,dict):
                raise ValueError('invalid depth evidence')
            if peer.get('cohort')!=self.worker.cohort_id:
                return {}
            for kind in ('questions','answers'):
                if not isinstance(peer.get(kind),dict):
                    raise ValueError('invalid depth evidence')
                for item in peer[kind].values():
                    if (not isinstance(item,dict) or type(item.get('spot')) is not bool
                            or not all(type(item.get(k)) is int for k in ('at','start','end'))):
                        raise ValueError('invalid depth interval')
            return peer
        except (OSError,ValueError) as error:
            if time.time()>=getattr(self,'warn_at',0):
                LOG.warning('event=peer_depth_evidence_invalid path=%s error=%s',self.other,error)
                self.warn_at = time.time()+60
            return {}

    async def step(self):
        # 問答均以本批次、會話及交付序號綁定。過期證據自動失效。
        peer = await asyncio.to_thread(self.peer_proof)
        now = time.time()
        questions = peer.get('questions',{}) if peer.get('cohort')==self.worker.cohort_id else {}
        answers = {}
        for name,q in questions.items():
            if 0<=now-q['at']/1e6<=4 and covers(self.rings.get(name,()),q,self.worker.spool.written):
                answers[name] = q
        changed = answers!=self.answers
        self.answers = answers
        for name,q in list(self.questions.items()):
            if now-q['at']/1e6>4:
                del self.questions[name]
                changed = True
        if changed or self.questions!=getattr(self,'published',{}):
            self.published = dict(self.questions)
            payload = dict(cohort=self.worker.cohort_id,questions=self.published,answers=answers)
            await asyncio.to_thread(publish,self.path,payload)
        for name,data in list(self.pending.items()):
            issue = data[2]
            covered = peer.get('cohort')==self.worker.cohort_id and peer.get('answers',{}).get(name)==issue
            joint = questions.get(name,{})
            same = joint.get('start')==issue['start'] and joint.get('end')==issue['end']
            if covered or same and abs(joint['at']-issue['at'])<2_000_000 or now-issue['since']/1e6>=1.5:
                await self.resolve(name,data,covered)
        await self.check_snapshots(now)

    async def retry_missing(self):
        # 持有者在取得快照後退出、或交接期間舊映像未回報邊界時，以同一租約排隊。
        now = time.time()
        for name,issue in list(self.summary.items()):
            if name.endswith('/books') or issue['status']!='unconfirmed':
                continue
            if now<max(issue['checked_us']/1e6+30,self.retry_at.get(name,0)):
                continue
            market,symbol,_ = name.split('/')
            self.retry_at[name] = now+30
            await self.worker.schedule.call('request_snapshot',market,symbol,int((now-20)*1e6))

    async def run(self):
        # 高頻深度不輪詢工作庫。對席工作檔只作短期提示，讀取錯誤不得中止 WS 收集。
        while not self.worker.stop.is_set():
            self.changed.clear()
            try:
                await self.step()
                await self.retry_missing()
            except (OSError,ValueError,sqlite3.Error):
                LOG.exception('event=depth_observation_failed slot=%s',self.slot)
            try:
                await asyncio.wait_for(self.changed.wait(),.35)
            except asyncio.TimeoutError:
                pass
