"""依提交序讀取原始分段，將可定位的輸入缺失交給重播報告。"""
from contextlib import closing, ExitStack
import gzip
import heapq
import json
from pathlib import Path
import sqlite3
import zlib

from common.segments import disk_names, first_seq, open_sealed
from common.channel_archive import archive_db, archived_segment, mirror_root, missing_scopes, read_catalog, replay_catalog
from common.protocol import ADAPTERS
from common.source_coverage import output_sources


def catalog_rows(path, table, columns, warn):
    # 熱盤目錄與冷盤清單都只讀取名稱和封段範圍。
    # 逐列讀取 SQLite 目錄，遇到損壞時保留來源路徑供警告定位。
    if path.is_file():
        try:
            with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True)) as db:
                if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
                    yield from db.execute(f'SELECT {columns} FROM {table}')
        except sqlite3.DatabaseError as exc:
            warn('unreadable input catalog', path=str(path), detail=str(exc))


def plan_archive(root, manifest):
    # 在建立輸出之前固定此 run 的目錄身分，舊版獨立 raw 仍可讀取。
    path = replay_catalog(root,manifest.get('run_id'))
    manifest['archive_identity'] = ('verified_hot' if path == archive_db(root) else
                                    'verified_cold' if path else 'unverified_raw')


def receipt_rows(catalog, run_id, query, args=()):
    # 只將唯讀來源的故障歸類為目錄不可讀，暫存索引寫入失敗須停止發布。
    try:
        with read_catalog(catalog,run_id) as db:
            yield from db.execute(query,args)
    except sqlite3.Error as exc:
        raise OSError(f'unreadable archive catalog: {catalog}: {exc}') from exc


def orphan_members(db, catalog, run_id, upper):
    # 來源總收據不見時，原成員收據仍可依名稱發現，禁止用無法核實的同名 raw 取代。
    query = 'SELECT DISTINCT m.source FROM members m LEFT JOIN sources s ON m.source=s.name WHERE s.name IS NULL'
    with closing(receipt_rows(catalog,run_id,query)) as rows:
        for name, in rows:
            first = first_seq(name)
            if 0 < first <= upper:
                db.execute('INSERT INTO replay_segments(name,first_seq,catalog) VALUES(?,?,?) ON CONFLICT(name) DO UPDATE '
                           'SET catalog=coalesce(replay_segments.catalog,excluded.catalog)',(name,first,str(catalog)))


def add_receipts(db, catalog, run_id, upper):
    # 一次併入一份已驗身分的目錄，半途讀壞時回滾這份清單，不留下半份收據。
    db.execute('SAVEPOINT catalog_import')
    try:
        db.execute('CREATE TEMP TABLE IF NOT EXISTS pending_sources(name TEXT PRIMARY KEY,first,last,digest)')
        db.execute('DELETE FROM pending_sources')
        query = 'SELECT name,first,last,digest FROM sources WHERE last<=?'
        with closing(receipt_rows(catalog,run_id,query,(upper,))) as rows:
            db.executemany('INSERT INTO pending_sources VALUES (?,?,?,?)',rows)
        conflict = db.execute('SELECT s.name FROM replay_segments s JOIN pending_sources p USING(name) '
                              'WHERE s.digest IS NOT NULL AND (s.digest<>p.digest OR s.first_seq<>p.first OR s.last_seq<>p.last) LIMIT 1').fetchone()
        if conflict:
            raise OSError(f'inconsistent source receipt: {conflict[0]}')
        changed = db.execute('INSERT INTO replay_segments SELECT name,first,last,digest,? FROM pending_sources WHERE true '
                             'ON CONFLICT(name) DO UPDATE SET first_seq=excluded.first_seq,last_seq=excluded.last_seq,'
                             'digest=excluded.digest,catalog=excluded.catalog WHERE replay_segments.digest IS NULL',(str(catalog),)).rowcount
        span = db.execute('SELECT min(first),sum(last-first+1),max(last) FROM pending_sources').fetchone()
        if span != (1,upper,upper):
            orphan_members(db,catalog,run_id,upper)
    except BaseException:
        db.execute('ROLLBACK TO catalog_import')
        raise
    finally:
        db.execute('RELEASE catalog_import')
    return changed


def plan_receipts(root, manifest, db, warn, sealed):
    # 熱目錄覆蓋不足時只用同一 run 的冷目錄補缺名稱，實體分卷另外核對摘要。
    upper = sealed if sealed is not None else manifest.get('raw_records')
    limit = upper if upper is not None else 2**63-1
    run_id = manifest.get('run_id')
    path = archive_db(root)
    if path.is_file():
        try:
            add_receipts(db,path,run_id,limit)
        except OSError as exc:
            warn('unreadable input catalog',path=str(path),detail=str(exc),invalidate=False)
    first,total,last = db.execute('SELECT min(first_seq),sum(last_seq-first_seq+1),max(last_seq) FROM replay_segments '
                                  'WHERE digest IS NOT NULL').fetchone()
    if upper == 0 or upper is not None and (first,total,last)==(1,upper,upper):
        return
    try:
        remote = mirror_root(root)
        if remote and archive_db(remote).is_file():
            alternate = archive_db(remote)
            if add_receipts(db,alternate,run_id,limit):
                warn('catalog_recovered_from_cold',path=str(path),cold_path=str(alternate),invalidate=False)
    except OSError as exc:
        warn('unavailable cold catalog',path=str(path),detail=str(exc),invalidate=False)


def segment_plan(root, manifest, db, warn):
    # 用暫存磁碟索引合併每日目錄及兩顆磁碟的封段名稱，按原始序號排序。
    db.execute('DROP TABLE IF EXISTS replay_segments')
    db.execute('CREATE TEMP TABLE replay_segments(name TEXT PRIMARY KEY, first_seq INTEGER, last_seq INTEGER,digest TEXT,catalog TEXT)')
    merged = manifest.get('schema_version') == 3
    sealed = manifest.get('sealed_through_seq')
    if sealed is None:
        for name in disk_names(root, '*.jsonl*'):
            if not name.endswith(('.jsonl', '.jsonl.gz', '.jsonl.gz.part', '.jsonl.part')):
                continue
            # 把磁碟檔名與已登記序號範圍合併，讓缺少整段檔案也能被辨認。
            if merged:
                name = name.removesuffix('.gz')
            try:
                first = first_seq(name)
            except ValueError:
                first = 0
            db.execute('INSERT OR IGNORE INTO replay_segments(name,first_seq) VALUES (?,?)', (name, first))
    if merged:
        catalogs = [] if manifest.get('continuous') else [('_state/merge.sqlite', 'segments', 'name,first_seq,last_seq')]
        if sealed is None:
            catalogs.insert(0, ('_state/cold_catalog.sqlite', 'files', 'name,first,last'))
        for path, table, fields in catalogs:
            entries = catalog_rows(root / path, table, fields, warn)
            db.executemany('INSERT OR REPLACE INTO replay_segments(name,first_seq,last_seq) VALUES (?,?,?)',
                           (row for row in entries if sealed is None or row[2] <= sealed))
        plan_receipts(root,manifest,db,warn,sealed)
    db.commit()
    return db.execute('SELECT name,first_seq,last_seq FROM replay_segments WHERE last_seq IS NULL OR last_seq>? '
                      'ORDER BY first_seq,name',(manifest.get('replay_after_seq',0),))


def open_input(root, name, merged, warn=None, recovered=None, run_id=None, receipt=None, rejected=None, archive_only=False):
    # 已封存的第三版沿用有雜湊和磁碟身分檢查的開檔流程。
    # gzip 檔先解壓再逐行讀取，呼叫端取得的每一行都對應原始 JSONL 的一筆紀錄。
    if merged and not name.endswith('.part'):
        try:
            if archive_only:
                return archived_segment(root,name,warn,recovered,run_id,receipt,decoded=True)
            return open_sealed(root, name, warn, recovered, run_id, receipt, rejected, decoded_archive=True)
        except sqlite3.DatabaseError as exc:
            raise OSError(f'cannot verify source catalog: {exc}') from exc
    path = root / 'raw' / name
    return gzip.open(path, 'rb') if name.endswith(('.gz', '.gz.part')) else path.open('rb')


def parse_record(line, require_newline):
    # 逐行解碼讓錯誤的 UTF-8 或 JSON 不會吞掉後面的完整紀錄。
    # 解析後驗證 seq 為合法正整數，供缺口偵測與排序使用。
    if isinstance(line, dict):
        # 歸檔端已用同一行的原始位元組驗證換行與摘要，直接沿用剛解碼的封裝。
        record = line
    else:
        if require_newline and not line.endswith(b'\n'):
            raise ValueError('incomplete JSONL line')
        record = json.loads(line)
    if not isinstance(record, dict) or type(record.get('seq')) is not int or not 0 < record['seq'] <= 2**63-1:
        raise ValueError('missing or invalid seq')
    return record


def check_envelope(record):
    # 空市場的控制事件合法；有市場的行情必須具備對應的原文或事件名稱。
    # 依 kind 檢查必填欄位及型別，Binance 深度資料還需要 session 以免跨線混用訂單簿。
    required = ['exchange', 'symbol', 'kind', 'channel', 'local_timestamp']
    if record.get('exchange') and record.get('symbol'):
        if record.get('kind') in ('ws', 'rest', 'message', 'data'):
            required.append('raw')
        if record.get('kind') == 'event':
            required.append('event')
        if record['exchange'] in ('binance', 'binance-futures') and str(record.get('channel')).startswith('depth'):
            required.append('session')
    missing = [key for key in required if key not in record or record[key] is None and key not in ('symbol', 'exchange')]
    if missing:
        raise ValueError('missing fields: ' + ', '.join(missing))
    if type(record['local_timestamp']) is not int:
        raise ValueError('invalid local_timestamp')
    if any(record[key] is not None and not isinstance(record[key], str) for key in ('exchange', 'symbol', 'kind', 'channel')):
        raise ValueError('invalid exchange, symbol, kind or channel')


class RunReader:
    def __init__(self, root, manifest, db, warnings, reset, recover, batch_size, invalidate_source=None):
        # 每個 run 各自追蹤提交游標，只有發現缺失才使行情狀態失效。
        # 從序號一開始追蹤應見的下一筆，並記下目前檔案位置供錯誤回報。
        self.root, self.manifest, self.db = Path(root), manifest, db
        self.warnings, self.reset = warnings, reset
        self.recover, self.batch_size = recover, batch_size
        self.merged = manifest.get('schema_version') == 3
        self.expected = manifest.get('replay_after_seq',0)+1
        self.at = None
        self.unverified_raw_segments = 0
        self.invalidate_source = invalidate_source
        self.missing = {}
        self.committed = None
        if recover and self.merged and not manifest.get('continuous'):
            rows = catalog_rows(self.root / '_state/merge.sqlite', 'output', 'written', self.issue)
            with closing(rows):
                self.committed = next((row[0] for row in rows), None)
            if self.committed is None and manifest['status'] != 'running':
                self.committed = manifest.get('raw_records')

    @property
    def position(self):
        # 只有發出警告時才組合完整路徑。
        # 回傳段名、行號及可取得的正式序號，供後續定位損壞的來源。
        name, line, seq = self.at
        return dict(path=str(self.root / 'raw' / name), line=line, seq=seq)

    def issue(self, reason, name=None, *, invalidate=True, **fields):
        # 記錄來源、行號及已知序號；未知缺口不能沿用舊簿或 ticker。
        # 需要重置時通知 mapper 重新暖機，避免將缺口前的狀態延伸到缺口之後。
        warning = dict(run=str(self.root), reason=reason, **fields)
        if name is not None:
            warning['path'] = str(self.root / 'raw' / name)
        self.warnings.append(warning)
        if invalidate:
            self.reset()

    def record_issue(self, reason, record, name=None, **fields):
        # 封裝殘缺時仍可按可信市場及已知 channel 歸屬；無商品時清除該頻道所有商品。
        market,channel,symbol = (record.get(k) for k in ('exchange','channel','symbol'))
        known = isinstance(market,str) and market in ADAPTERS and isinstance(channel,str) and output_sources(ADAPTERS[market],channel)
        if known and self.invalidate_source:
            symbol = symbol if isinstance(symbol,str) and symbol else None
            self.invalidate_source(market,symbol,channel)
            self.issue(reason,name,invalidate=False,exchange=market,symbol=symbol,channel=channel,**fields)
        else:
            self.issue(reason,name,**fields)

    def gap(self, end, name=None, **fields):
        # 一次標示整個缺少的區間，避免為大量連續缺行建立逐筆物件。
        # 缺口範圍從下一個預期序號開始，完整區間只需一筆警告。
        if end >= self.expected:
            scopes = [s for s in self.missing.get(name, ()) if s['first_seq'] <= end and self.expected <= s['last_seq']]
            if scopes and self.invalidate_source:
                for scope in scopes:
                    self.invalidate_source(scope['exchange'], scope['symbol'], scope['channel'])
                fields['affected_sources'] = scopes
            self.issue('sequence gap', name, invalidate=not scopes or not self.invalidate_source,
                       first_seq=self.expected, last_seq=end, **fields)
            self.expected = end + 1

    def invalid_payload(self, record, exc, item):
        # 原生訊息的缺欄或解析錯誤也保留行號與批內成員，而非只有總次數。
        # 逐筆保存受影響的市場、商品與來源，讓同一封包裡的有效成員仍能輸出。
        fields = dict(self.position, exchange=record['exchange'], symbol=record['symbol'],
                      channel=record['channel'], detail=str(exc))
        if item is not None:
            fields['item_index'] = item
        stateful = record['exchange'] in ('binance', 'binance-futures') and (
            record['channel'].startswith('depth') or record['channel'] in ('ticker', 'markPrice@1s', 'openInterest'))
        if stateful and self.invalidate_source:
            self.invalidate_source(record['exchange'],record['symbol'],record['channel'])
        self.issue('invalid payload', invalidate=stateful and not self.invalidate_source, **fields)

    def open_segment(self, name):
        # 以凍結收據檢查同名 raw 與兩側目錄，任何替用或缺段皆附具體來源。
        row = self.db.execute('SELECT first_seq,last_seq,digest,catalog FROM replay_segments WHERE name=?',(name,)).fetchone()
        receipt,catalog = row[:3] if row[2] else None,row[3]
        if self.manifest.get('continuous'):
            from common.legacy_archive import continuous_segment
            if not receipt:
                raise OSError(f'{name}: missing verified archive receipt')
            return continuous_segment(self.root,self.manifest,name,receipt)
        confirmed = (self.manifest.get('archive_identity') in ('verified_hot','verified_cold')
                     and self.manifest.get('capture_mode')=='sealed_workers' and self.manifest['status']=='stopped')
        archive_only = receipt is None and (bool(catalog) or confirmed) and not name.endswith('.part')
        if archive_only:
            self.issue('missing archive source receipt',name,invalidate=False)
        elif receipt is None:
            self.unverified_raw_segments += 1
        def archive_warning(path, detail):
            # 受損頻道獨立回報；外層依接下來的實際序號重設狀態。
            try:
                scopes = missing_scopes(self.root,name,path,Path(catalog) if catalog else None,self.manifest.get('run_id'))
            except (OSError,sqlite3.Error,KeyError):
                scopes = []
            self.missing.setdefault(name, []).extend(scopes)
            self.issue('unreadable channel archive', name, invalidate=not scopes, archive_path=path,
                       affected_sources=scopes, detail=detail)
        def recovered(path, alternate):
            # 已從相符的完整鏡像恢復，毋須使訂單簿失效。
            self.issue('recovered_from_cold',name,invalidate=False,archive_path=path,cold_path=alternate)
        def rejected(detail):
            # 未通過收據的同名 raw 不可提供列；另從已驗證的分卷恢復。
            self.issue('raw_receipt_mismatch',name,invalidate=False,detail=detail)
        return open_input(self.root,name,self.merged,archive_warning,recovered,self.manifest.get('run_id'),receipt,rejected,archive_only)

    def lines(self, name, last=None, legacy=False):
        # 開檔、解壓或單行失敗分開處理，仍可前往下一行或下一段。
        # 解析結果帶序號、檔名、行號及記錄，供上層驗證順序並標記錯誤。
        partial = name.endswith('.part')
        if partial and not self.recover:
            self.issue('unsealed segment skipped', name, expected_seq=self.expected)
            return
        if partial and self.merged and self.committed is None:
            self.issue('missing committed boundary for partial segment', name, expected_seq=self.expected)
            return
        number = previous = 0
        try:
            with self.open_segment(name) as source:
                for number, line in enumerate(source, 1):
                    if partial and self.committed is not None and self.expected > self.committed:
                        break
                    try:
                        record = parse_record(line, not legacy)
                    except (ValueError, RecursionError) as exc:
                        self.issue('invalid JSONL', name, invalidate=not legacy, line=number, detail=str(exc),
                                   expected_seq=self.expected)
                        continue
                    seq = record['seq']
                    if legacy and seq <= previous:
                        self.issue('non-increasing legacy sequence', name, invalidate=False,
                                   line=number, seq=seq, previous_seq=previous)
                        continue
                    previous = seq
                    if partial and self.committed is not None and seq > self.committed:
                        break
                    if last is not None and seq > last:
                        self.issue('outside sealed range', name, invalidate=False, line=number, seq=seq, last_seq=last)
                        continue
                    yield seq, name, number, record
        except (OSError, EOFError, zlib.error) as exc:
            self.issue('unreadable segment', name, invalidate=not legacy, after_line=number,
                       expected_seq=self.expected, detail=str(exc))

    def segment_records(self, segments):
        # 在封段邊界也核對序號，因此整個尾段缺失仍會列出範圍。
        # 以目錄中的首末序號約束每一段，使尾端缺失也能使狀態失效。
        for name, first, last in segments:
            if name.endswith('.part') and self.committed is not None and first > self.committed:
                continue
            if first:
                self.gap(first - 1, name)
            yield from self.lines(name, last)
            if last is not None:
                self.gap(last, name)
            self.missing.pop(name, None)

    def legacy_records(self, segments):
        # 舊版各檔序號可能交錯；少量檔案串流合併，大量檔案改用磁碟排序。
        # 不同來源檔可能在全域序號上交錯，排序後才能正確重建跨 channel 狀態。
        count = self.db.execute('SELECT count(*) FROM replay_segments').fetchone()[0]
        if count <= 32:
            with ExitStack() as stack:
                sources = [stack.enter_context(closing(self.lines(name, legacy=True))) for name, _, _ in segments]
                yield from heapq.merge(*sources, key=lambda item: item[0])
            return
        self.db.execute('CREATE TEMP TABLE legacy_sort(seq INTEGER, name TEXT, line INTEGER, payload TEXT, '
                        'PRIMARY KEY(seq,name,line)) WITHOUT ROWID')
        try:
            staged = 0
            for name, _, _ in segments:
                for seq, _, number, record in self.lines(name, legacy=True):
                    self.db.execute('INSERT INTO legacy_sort VALUES (?,?,?,?)', (seq, name, number, json.dumps(record)))
                    staged += 1
                    if staged % self.batch_size == 0:
                        self.db.commit()
            self.db.commit()
            for seq, name, number, payload in self.db.execute('SELECT * FROM legacy_sort ORDER BY seq,name,line'):
                yield seq, name, number, json.loads(payload)
        finally:
            self.db.execute('DROP TABLE legacy_sort')

    def records(self):
        # 全程只留目前一筆及必要的合併游標；缺口兩側的成交保留同一去重索引。
        # 依 seq 忽略重複或倒序列，缺口留下報告，再將有效封裝交給 mapper。
        if 'history_view' in self.manifest:
            from .history_input import joined
            yield from joined(self)
            return
        segments = segment_plan(self.root, self.manifest, self.db, self.issue)
        legacy = not self.merged and self.db.execute(
            "SELECT 1 FROM replay_segments WHERE name LIKE '%.jsonl' LIMIT 1").fetchone()
        if legacy and self.db.execute("SELECT 1 FROM replay_segments WHERE name NOT LIKE '%.jsonl' LIMIT 1").fetchone():
            raise ValueError('mixed legacy and v2 segments')
        source = self.legacy_records(segments) if legacy else self.segment_records(segments)
        with closing(segments), closing(source):
            for seq, name, number, record in source:
                if seq < self.expected:
                    self.issue('duplicate/reversed sequence', name, invalidate=False, line=number, seq=seq,
                               expected_seq=self.expected)
                    continue
                self.gap(seq - 1, name, line=number)
                self.expected = seq + 1
                try:
                    check_envelope(record)
                except ValueError as exc:
                    self.record_issue('invalid envelope',record,name,line=number,seq=seq,detail=str(exc))
                    continue
                if legacy:
                    record['legacy_schema'] = True
                self.at = name, number, seq
                if self.manifest.get('history_snapshot') and record.get('history_reset_before'):
                    self.issue('historical input discontinuity',name,line=number,seq=seq)
                yield record
        end = self.manifest.get('sealed_through_seq')
        if end is None:
            end = self.committed if self.manifest['status'] == 'running' else self.manifest.get('raw_records')
        if end is not None:
            self.gap(end, '.')
