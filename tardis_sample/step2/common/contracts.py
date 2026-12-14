"""可攜歸檔的設定版本、驗證水位與 CSV 交付收據。"""
import hashlib
import json
from pathlib import Path

from .source_coverage import capture_end, output_sources

VERSION = 1
CATALOG = """
CREATE TABLE IF NOT EXISTS configurations(hash TEXT PRIMARY KEY,payload TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS prefixes(version INTEGER PRIMARY KEY,seq INTEGER,through_us INTEGER,config TEXT,
                                    UNIQUE(seq,through_us,config));
CREATE INDEX IF NOT EXISTS prefix_time ON prefixes(through_us,seq);
"""


def digest(path):
    # 逐塊計算大型輸出，不複製整份 CSV。
    value = hashlib.sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda:stream.read(1048576),b''):
            value.update(chunk)
    return value.hexdigest()


def cohort_id(manifest):
    # 舊版每次換席都重建 run，舊有游標毋須搬移。
    return manifest.get('cohort_id',manifest.get('run_id'))


def cohort(manifest):
    # 保存生效的原生設定。行情首末接收證據由 02 另列。
    config = manifest.get('config',{})
    return dict(cohort_run_id=manifest.get('run_id'),cohort_id=cohort_id(manifest),identity=manifest.get('identity',{}),
                from_us=manifest.get('started_us'),to_us_exclusive=capture_end(manifest),
                settings=config.get('market_settings',{}))


def publish_prefix(db, seq, through, cohorts):
    # 與 verified 同一交易提交。相同序號亦可有多個接收水位或設定版本。
    payload = json.dumps(cohorts,sort_keys=True,separators=(',',':'))
    key = hashlib.sha256(payload.encode()).hexdigest()
    db.execute('INSERT OR IGNORE INTO configurations VALUES(?,?)',(key,payload))
    db.execute('INSERT OR IGNORE INTO prefixes(seq,through_us,config) VALUES(?,?,?)',(seq,through,key))


def select_prefix(db, minimum, mode, pin):
    # 舊 verified 序號一併參與排序，已升級者只選不可變的版本。
    minimum = 0 if minimum is None else minimum
    order = 'seq DESC,through_us DESC,version DESC' if mode=='latest' else 'through_us,seq,version'
    modern = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='prefixes'").fetchone()
    query = 'SELECT seq,through_us,NULL version,NULL config FROM verified'
    if modern:
        query += (' WHERE NOT EXISTS(SELECT 1 FROM prefixes WHERE prefixes.seq=verified.seq) '
                  'UNION ALL SELECT p.seq,p.through_us,p.version,p.config FROM prefixes p '
                  'JOIN verified v ON v.seq=p.seq AND v.through_us>=p.through_us')
    query = f'SELECT * FROM ({query}) WHERE through_us>=? AND (? IS NULL OR seq=?) ORDER BY {order} LIMIT 1'
    proof = db.execute(query,(minimum,pin,pin)).fetchone()
    if not proof:
        if pin is not None:
            raise ValueError(f'unverified sequence or insufficient receive margin: {pin}')
        raise ValueError('requested receive margin still has unmerged worker input; retry after buffered merge')
    seq,through,version,key = proof
    if key is None:
        return seq,through,dict(status='legacy_unverified')
    row = db.execute('SELECT payload FROM configurations WHERE hash=?',(key,)).fetchone()
    if not row or hashlib.sha256(row[0].encode()).hexdigest()!=key:
        raise ValueError('archive configuration checksum mismatch')
    return seq,through,dict(status='verified',version=version,sha256=key,cohorts=json.loads(row[0]))


def source_intervals(manifest, mapper):
    # 逐批展開，避免將不同批次的商品與頻道互作笛卡兒積。
    history = manifest.get('configuration_history',{})
    high = capture_end(manifest)
    for entry in history.get('cohorts',[]):
        low = entry.get('from_us')
        end = entry.get('to_us_exclusive')
        if low is None:
            continue
        if high is not None:
            end = min(high,end) if end is not None else high
        if end is None or end<=low:
            continue
        for market,settings in entry['settings'].items():
            for channel in settings['channels']:
                for target in output_sources(mapper.family,channel):
                    if target not in mapper.types.get(market,()):
                        continue
                    role = ('partial' if target=='derivative_ticker' and mapper.family!='bybit' else
                            'alternative' if mapper.family=='okx' and target=='trades' else 'required')
                    for symbol in settings['symbols']:
                        yield dict(exchange=market,symbol=symbol,channel=channel,type=target,role=role,
                                   from_us=low,to_us_exclusive=end,cohort_run_id=entry.get('cohort_run_id'),
                                   cohort_id=entry.get('cohort_id',entry.get('cohort_run_id')))


def csv_receipts(root, db):
    # 檔案關閉及雙批次合併完成後才取版，表頭空檔也出具收據。
    for file in sorted(Path(root).glob('*/*/*.csv')):
        name = file.relative_to(root).as_posix()
        count,low,high = db.execute('SELECT count,low,high FROM files WHERE path=?',(name,)).fetchone() or (0,None,None)
        receipt = dict(path=name,schema_version=VERSION,rows=count,first_us=low,last_us=high,
                       bytes=file.stat().st_size,sha256=digest(file))
        yield f'{json.dumps(name)}: {json.dumps(receipt)}'
