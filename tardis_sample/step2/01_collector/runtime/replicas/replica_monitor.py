"""副本覆蓋、序號觀察及保守交接判定；不建立或修補訂單簿。"""
import time
from functools import lru_cache
from common import LOG
from common.depth_links import observed_anchors, reachable_update
from ..network.transport import adapter
from ..redundancy import source_inventory


class Monitor:
    """監測使用提交證據；程序存活或訂閱 ACK 都不等於資料完整。"""
    def __init__(self, store, config):
        # 合併器在同一交易所的資料庫核對原生前序證據。
        self.store = store
        self.db = store.db
        self.config = config
        self.options = config['redundancy']
        self.edge_tables = ('main.edges',) if store.continuous else ('main.edges', 'archive.edges')

    def chain(self, feed, start, end):
        # 按終點遞增讀取。兩席可以從同一前序分岔，後續更新可接任一已到達的序號。
        edges = self.db.execute(
            'SELECT u,previous,first FROM all_edges WHERE feed=? AND u>? AND u<=? AND reset=0 ORDER BY u',
            (feed, start, end))
        spot_depth = feed.startswith('binance/') and feed.endswith('/depth@100ms')
        return reachable_update(start,end,edges,spot_depth)

    def requeue_saved_gaps(self):
        # 舊工作庫升級時，只重查仍保有終點證據的缺口。入列和版本標記一起提交。
        version = self.db.execute('PRAGMA main.user_version').fetchone()[0]
        if version >= 2:
            return
        condition = " AND g.worker='__merged__' AND g.feed GLOB 'binance-futures/*/depth@0ms'" if version else ''
        with self.db:
            for table in self.edge_tables:
                # 直接使用兩份索引的 (feed,u)，避免為舊歸檔展開整個聯集。
                self.db.execute(
                    'INSERT OR IGNORE INTO dirty_gaps(gap) SELECT g.rowid FROM gaps g '
                    f'WHERE g.resolved<>1 {condition} AND EXISTS (SELECT 1 FROM {table} e '
                    'WHERE e.feed=g.feed AND e.u=g.end_u AND e.reset=0)')
            self.db.execute('PRAGMA main.user_version=2')

    def neighbors(self, feed, node, forward):
        # 分開使用熱庫和舊歸檔的原生索引；重置、自環及無前序的快照不參與。
        source,target = ('previous','u') if forward else ('u','previous')
        adjacent = set()
        for table in self.edge_tables:
            rows = self.db.execute(f'SELECT DISTINCT {target} FROM {table} WHERE feed=? AND {source}=? '
                                   "AND reset=0 AND previous<u AND feed GLOB 'binance-futures/*/depth@0ms'",
                                   (feed,node))
            adjacent.update(value for value, in rows)
        return tuple(adjacent)

    def check_fork(self, ident, feed, start, end, latest, edges):
        # 同一商品必須同時有共同前序和共同後繼，才撤銷跨席誤報。
        before,after = observed_anchors(start,end,lambda u: edges(feed,u,False),lambda u: edges(feed,u,True))
        if after is not None:
            self.db.execute('INSERT OR REPLACE INTO fork_proofs VALUES(?,?,?)',(ident,before,after))
            self.db.execute('UPDATE gaps SET resolved=1 WHERE rowid=?',(ident,))
            self.db.execute('DELETE FROM fork_watch WHERE gap=?',(ident,))
            LOG.info('event=merged_depth_fork_covered feed=%s from=%s to=%s before=%s after=%s',
                     feed,start,end,before,after)
        else:
            self.db.execute('INSERT OR REPLACE INTO fork_watch SELECT ?,max(seq),?,? FROM main.edges '
                            'WHERE feed=? AND u=? AND reset=0 HAVING max(seq) IS NOT NULL',
                            (ident,latest,before is None,feed,end))

    def retry_forks(self, latest, edges):
        # 匯合或分岔證據可在缺口範圍之外晚到。只重查有新深度邊、終點仍在工作庫的來源。
        self.db.execute('DELETE FROM fork_watch WHERE NOT EXISTS '
                        '(SELECT 1 FROM main.edges WHERE seq=fork_watch.endpoint_seq)')
        rows = self.db.execute('SELECT g.rowid,g.feed,g.start_u,g.end_u,w.need_parent,w.checked_seq '
                               'FROM fork_watch w JOIN gaps g ON g.rowid=w.gap WHERE w.checked_seq<?',
                               (latest,)).fetchall()
        if not rows:
            return
        # 所有待查缺口共用一次增量掃描。缺少祖先時只在相應的較早連結到達後再查。
        changed = dict(self.db.execute('SELECT feed,min(u) FROM main.edges NOT INDEXED WHERE seq>? AND reset=0 '
                                       'AND previous<u GROUP BY feed',(min(row[-1] for row in rows),)))
        for ident,feed,start,end,need_parent,_ in rows:
            if feed in changed and (not need_parent or changed[feed]<=end):
                self.check_fork(ident,feed,start,end,latest,edges)
        self.db.execute('UPDATE fork_watch SET checked_seq=? WHERE checked_seq<?',(latest,latest))

    def resolve_gaps(self):
        # 用跨路序號邊串接缺口；無法串接只回報未覆蓋，不憑較大 u 宣稱已補齊。
        # 待查缺口在等待期限後仍無覆蓋證據時，會列入健康報告。
        self.requeue_saved_gaps()
        now = time.time()
        rows = self.db.execute('SELECT rowid,worker,feed,start_u,end_u FROM gaps WHERE rowid IN (SELECT gap FROM dirty_gaps)').fetchall()
        with self.db:
            latest = self.db.execute('SELECT coalesce(max(seq),0) FROM main.edges').fetchone()[0]
            edges = lru_cache(maxsize=4096)(self.neighbors)
            for ident, worker, feed, start, end in rows:
                self.db.execute('DELETE FROM dirty_gaps WHERE gap=?', (ident,))
                cursor = self.chain(feed,start,end)
                if cursor >= end:
                    self.db.execute('UPDATE gaps SET resolved=1 WHERE rowid=?', (ident,))
                    self.db.execute('DELETE FROM fork_watch WHERE gap=?',(ident,))
                    LOG.info('event=single_path_gap_covered worker=%s feed=%s from=%s to=%s', worker, feed, start, end)
                elif worker=='__merged__' and feed.startswith('binance-futures/') and feed.endswith('/depth@0ms'):
                    self.check_fork(ident,feed,start,end,latest,edges)
            self.retry_forks(latest,edges)
            due = now - self.options['match_wait_seconds']
            for worker, feed, start, end in self.db.execute('SELECT worker,feed,start_u,end_u FROM gaps WHERE resolved=0 AND created<=?', (due,)):
                LOG.error('event=uncovered_sequence_gap worker=%s feed=%s from=%s to=%s', worker, feed, start, end)
            self.db.execute('UPDATE gaps SET resolved=2 WHERE resolved=0 AND created<=?', (due,))
        return [r[0] for r in self.db.execute('SELECT DISTINCT feed FROM gaps WHERE resolved=2 ORDER BY feed')]

    def snapshot_requests(self):
        # 歷史缺口不會被新快照補回；每個缺口只要求一次重新初始化。
        # 回傳缺口的資料列 ID 和來源名稱，供排程器只提升相關商品的快照優先級。
        return self.db.execute("SELECT rowid,feed FROM gaps WHERE worker='__merged__' AND resolved=2 "
                               "AND rowid NOT IN (SELECT gap FROM snapshot_requests)").fetchall()

    def stopped(self):
        # 停止時分開記錄必要、靜默選用來源及未覆蓋的歷史缺口。
        observed = self.store.observed_feeds()
        inventory = source_inventory(self.config)
        missing = sorted(set(inventory) - observed)
        optional = [name for name in missing if inventory[name]['channel'] in
                    adapter(inventory[name]['exchange']).optional_channels]
        required = sorted(set(missing) - set(optional))
        gaps = self.resolve_gaps()
        written, = self.db.execute('SELECT written FROM output').fetchone()
        uncertain = dict(self.db.execute('SELECT name,value FROM totals')).get('identity_unverified', 0)
        return dict(status='stopped',updated_us=time.time_ns()//1000,workers={},raw_records=written,
                    data_quality='incomplete' if required or gaps else 'observed_not_proven_complete',
                    observed_sources=sorted(observed),missing_required_sources=required,silent_optional_sources=optional,
                    identity_unverified_events=uncertain,uncovered_gaps=gaps,silent_or_unverified=[])

    def snapshot_requested(self, gap):
        # 排程已持久化後才確認；崩潰重送只會更新同一個共用任務。
        # 把已排程的缺口 ID 存入資料庫，下次掃描可跳過該項。
        with self.db: self.db.execute('INSERT OR IGNORE INTO snapshot_requests VALUES(?)', (gap,))
