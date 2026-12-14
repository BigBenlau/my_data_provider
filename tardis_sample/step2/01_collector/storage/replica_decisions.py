"""副本歸屬、衝突分類與序號證據，交易由 MergeStore 統一管理。"""
import time
from ..runtime.network.transport import key
from .window import WINDOW_US
from ..runtime.redundancy import stable_json


class ReplicaDecisions:
    def consume(self, worker, record):
        # 連線事件只進狀態日誌；正式輸出只包含原生行情及 REST 回應。
        # 對行情交由 adapter 拆出可識別事件，再由合併器決定哪些記錄要提交。
        if record.get('kind') == 'event':
            if record.get('event')=='coverage_changed':
                self.db.execute('INSERT OR IGNORE INTO coverage_changes VALUES(?,?,?,?)',
                                (worker,key(record),record['local_timestamp'],stable_json(record['details'])))
                return
            if record.get('event') in ('disconnected','connect_attempt','ws_rate_limited','depth_recovery','depth_recovered'):
                self.db.execute('INSERT INTO transport_log(worker,feed,event,details,received) VALUES(?,?,?,?,?)',
                                (worker,key(record),record['event'],stable_json(record.get('details',{})),record['local_timestamp']))
            self.notice(record.get('event', 'worker_event'), worker=worker,
                        feed=key(record), details=record.get('details', {}))
            return
        try: events = self.decoder.events(record)
        except (ValueError, KeyError, TypeError) as exc:
            self.session_fault(worker,record,'invalid_payload')
            self.notice('invalid_payload', worker=worker, feed=key(record), reason=str(exc))
            self.stage(dict(record, identity_unverified=True, validation_error=str(exc)))
            return
        for event in events:
            self.observe_marker(worker, event)
            self.merge(worker, event)

    def identities(self, strong, feed_id, ident, fingerprint, received):
        # 同一次索引查詢辨識相同原文與變體；無歷史索引時省去空資料庫查詢。
        if not strong: return None, None
        conflict = None
        tables = ('seen', 'archive.seen') if self.archive.has_seen else ('seen',)
        # 以來源、原生身分及摘要查詢，讓呼叫端區分已知內容和同 ID 的其他版本。
        for table in tables:
            query = f'SELECT seq,digest FROM {table} WHERE feed=? AND ident=?'
            rows = (self.db.execute(query+' AND received BETWEEN ? AND ?',(feed_id,ident,received-WINDOW_US,received+WINDOW_US))
                    if self.continuous else self.db.execute(query,(feed_id,ident)))
            for sequence, digest in rows:
                if digest == fingerprint: return sequence, None
                if conflict is None: conflict = []
                conflict.append(sequence)
        return None, conflict

    def merge(self, worker, event):
        # 衝突版本保留；只有內容相同的已知副本才省略輸出。
        record = event['record']; feed = key(record)
        feed_id = self.feed_key(feed)
        ident, digest = self.packed_key(event['ident']), self.packed_key(event['digest'])
        # 先查同一事件的已知版本，再為需要保留的記錄分配正式序號。
        existing, conflict = self.identities(event['strong'], feed_id, ident, digest, record['local_timestamp'])
        if not event['strong']: record = dict(record, identity_unverified=True)
        duplicate = existing is not None
        if duplicate and self.duplicate_floor is not None:
            self.duplicate_floor[worker] = min(existing,self.duplicate_floor.get(worker,existing))
        if existing is None:
            if not event['strong']:
                self.counters['identity_unverified'] = self.counters.get('identity_unverified',0)+1
            # 合併來源跨 worker session 持續觀察，兩路同時重連也不能隱藏缺口。
            if event['marker']:
                merged = dict(event, record=dict(record, session='merged'))
                self.observe_marker('__merged__', merged)
            if conflict:
                category = self.classify_conflict(worker,feed,conflict,event)
                record = dict(record, conflict_category=category)
            if self.importing and worker!='legacy' and event['strong']:
                from .segments.predecessor import matching_original
                record = matching_original(self,(feed_id,ident,digest),record)
            existing = self.stage(record, bool(conflict))
            if event['strong'] or event['marker'] or not self.continuous:
                self.db.execute('INSERT INTO seen VALUES(?,?,?,?,?,?)',
                                (existing, feed_id, ident, digest, event['strong'], record['local_timestamp']))
            if conflict and not self.continuous:
                self.db.executemany('INSERT OR IGNORE INTO protected_seq VALUES(?)', [(n,) for n in [existing,*conflict]])
            if event.get('variant') and (event['strong'] or not self.continuous):
                v = event['variant']; self.db.execute('INSERT INTO variants VALUES(?,?,?)', (existing, v['digest'], v['category']))
            if event['marker']:
                m = event['marker']
                self.db.execute('INSERT INTO edges VALUES(?,?,?,?,?,?)',
                                (existing, feed, m['u'], m['previous'], m['first'], m['reset']))
        if self.continuous:
            self.archive.record(worker,feed_id,existing,self.input_seq,duplicate)
            if record.get('archive_warmup'):
                self.archive.snapshot(record,existing)
            if not duplicate and not conflict and event.get('trade_clock'):
                tid,stamp = event['trade_clock']
                if record['local_timestamp'] - stamp > WINDOW_US:
                    self.notice('late_trade',feed=feed,trade_id=tid,seq=existing,trade_us=stamp,received_us=record['local_timestamp'])
        else:
            self.evidence.record(existing, worker, event, feed_id, self.input_seq, duplicate)

    def classify_conflict(self, worker, feed, versions, event):
        # 同一 ID 可能已有多個變體；任何相符的內容基線都能辨認發布欄位差異。
        # 逐一與先前版本比較，將已知的發布時間差異與其他內容衝突分類。
        for previous in versions:
            category = self.variant_category(event,previous)
            if category != 'native_content_conflict':
                break
        created = time.time()
        record = event['record']
        fields = None
        if category=='native_content_conflict' and record['exchange']=='coinbase' and record['channel']=='ticker':
            from .window import changed_fields
            fields = changed_fields(self,previous,record)
        # 只調整日誌。額外統計欄位的原文及 02 的去重類別不變。
        rolling = fields and set(fields)<={'volume_24h','volume_30d','open_24h','high_24h','low_24h'}
        if rolling or category in ('publication_timestamp_variant', 'rolling_statistics_variant'):
            # 與逐筆衝突及原文在同一次交易計數，輸入重送不會重複計入摘要。
            record = event['record']
            self.db.execute('INSERT INTO variant_notice_counts VALUES(?,?,?,?,1) '
                            'ON CONFLICT(minute,market,channel,category) DO UPDATE SET total=total+1',
                            (int(created // 60), record['exchange'], record['channel'], 'rolling_statistics_notice' if rolling else category))
        else:
            from .window import changed_fields
            if fields is None:
                fields = changed_fields(self,previous,event['record'])
            if self.continuous:
                self.db.execute('INSERT INTO conflict_fields VALUES(?,?)',(self.sequence+1,stable_json(fields)))
            self.notice('content_conflict',worker=worker,feed=feed,previous_seq=previous,seq=self.sequence+1,
                        category=category,changed_fields=fields)
        self.db.execute('INSERT INTO conflicts VALUES(?,?,?,?,?)',(feed,created,previous,self.sequence+1,category))
        return category

    def variant_category(self, event, previous):
        # 舊索引沒有分類指紋時仍視為一般衝突，不推測未保存的欄位。
        # 回傳衝突類別供稽核，實際保留的原文由合併流程寫入。
        variant = event.get('variant')
        old = self.db.execute('SELECT digest,category FROM variants WHERE seq=?', (previous,)).fetchone()
        if not old and not self.continuous:
            old = self.db.execute('SELECT digest,category FROM archive.variants WHERE seq=?', (previous,)).fetchone()
        if variant and old and old[0] == variant['digest']: return variant['category']
        return 'native_content_conflict'

    def session_fault(self,worker,record,reason):
        # 群組仍在收訊時也能回報原生序號或解析異常，交接只針對同一實際會話。
        # 將異常連同 worker、來源與 session 留存，供追查異常來源。
        if worker!='__merged__' and record.get('kind')=='ws':
            self.db.execute('INSERT OR REPLACE INTO session_faults VALUES(?,?,?,?,?)',
                            (worker,key(record),record.get('session',''),reason,time.time()))

    def observe_marker(self, worker, event):
        # 只使用 adapter 宣告的前序規則；不建立訂單簿或推測無連續語義的 ID。
        # 保留來源提供的前後更新關係，核對另一副本是否補齊缺口。
        marker = event['marker']
        if marker is None: return
        record = event['record']; feed = key(record); session = record.get('session', '')
        if self.continuous and worker!='__merged__':
            self.db.execute('INSERT OR REPLACE INTO marker_times VALUES(?,?,?,?)',(worker,feed,session,record['local_timestamp']))
        old = self.db.execute('SELECT session,u FROM markers WHERE worker=? AND feed=? AND session=?', (worker, feed,session)).fetchone()
        if worker == '__merged__' and old and event['snapshot']: return
        if old and old[0] == session and not marker['reset'] and marker['u'] > old[1]:
            gap = marker['previous'] is not None and marker['previous'] != old[1]
            if marker['previous'] is None and marker['first'] is not None: gap = marker['first'] > old[1] + 1
            if gap:
                self.session_fault(worker,record,'sequence_gap')
                self.db.execute('INSERT INTO gaps(worker,feed,start_u,end_u,created) VALUES(?,?,?,?,?)',
                                (worker, feed, old[1], marker['u'], time.time()))
                self.notice('worker_sequence_gap', worker=worker, feed=feed, previous=old[1], current=marker['u'])
        if not old or old[0] != session or marker['reset'] or marker['u'] > old[1]:
            self.db.execute('INSERT OR REPLACE INTO markers VALUES(?,?,?,?)', (worker, feed, session, marker['u']))
