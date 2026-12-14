"""全檔驗證先於時間窗選取。格式損壞可隔離，儲存與版本錯誤中止整批。"""
import csv
from functools import lru_cache
import gzip
import zlib

from common import dec
from common.contracts import digest, VERSION
from .event_window import CsvIdentityError, signature


@lru_cache(maxsize=32768)
def number(value):
    # 價量接受有限十進位，重複價位避免反覆解析。
    return dec(value)


def timestamp_us(value):
    # 禁止小數、符號、超出可表達 UTC 年份的時間。
    if not value.isascii() or not value.isdigit() or len(value)>18 or (len(value)==18 and value>='253402300800000000'):
        raise ValueError('invalid timestamp')
    return int(value)


def validate(values, width, market, symbol, target):
    # 每種格式的必要欄位不同，衍生品尚未收到的欄位及原生缺側可以留白。
    if len(values)!=width:
        raise ValueError(f'expected {width} columns, found {len(values)}')
    if values[0]!=market or values[1]!=symbol:
        raise ValueError('identity mismatch')
    stamp = timestamp_us(values[2])
    timestamp_us(values[3])
    if target in ('trades','liquidations'):
        if target=='trades' and not values[4].strip():
            raise ValueError('missing trade id')
        if values[5] not in ('buy','sell'):
            raise ValueError('invalid side')
        number(values[6])
        number(values[7])
    else:
        if target=='derivative_ticker' and values[4]:
            timestamp_us(values[4])
        for v in values[4:]:
            if v:
                number(v)
    return stamp


def receipt_for(report, path):
    # 舊報告只比對存在的列數與時間欄位，不能將窗口內筆數當作整檔。
    if path is None:
        return None
    key = '/'.join(path.parts[-3:])
    return dict(rows=report.get('rows',{}).get(key),bounds=report.get('timestamp_ranges',{}).get(key),
                identity=report.get('csv_receipts',{}).get(key),key=key,required='csv_receipts' in report)


def verify_totals(receipt, count, low, high):
    # 表頭空檔為零列，與空白檔及截斷檔分開。
    if receipt and receipt['rows'] is not None and receipt['rows']!=count:
        raise ValueError(f"expected {receipt['rows']} rows, found {count}")
    if receipt and receipt['bounds'] is not None and receipt['bounds']!=[low,high]:
        raise ValueError(f"expected range {receipt['bounds']}, found {[low,high]}")


def verify_delivery(path, receipt, count, low, high):
    # 逐項核對版本化收據，舊報告沒有摘要時只核對已知欄位。
    verify_totals(receipt,count,low,high)
    if not receipt or not receipt['required']:
        return
    item = receipt['identity']
    if not item or item.get('path')!=receipt['key'] or item.get('schema_version')!=VERSION:
        raise ValueError('missing or incompatible CSV receipt')
    if (count,low,high)!=(item.get('rows'),item.get('first_us'),item.get('last_us')):
        raise ValueError('CSV receipt totals mismatch')
    if path.stat().st_size!=item.get('bytes') or digest(path)!=item.get('sha256'):
        raise ValueError('CSV bytes or SHA-256 mismatch')


def read_rows(path, schema, *, invalid=None, receipt=None):
    # 整檔讀到底以驗證 gzip 尾部。僅攔截可歸因於檔案內容的例外。
    opener = gzip.open if path.name.endswith('.gz') else open
    market, target = path.parent.parent.name, path.parent.name
    symbol = path.name.removesuffix('.gz').removesuffix('.csv').split('_',1)[1]
    count = 0
    low = high = reader = None
    values = []
    try:
        with opener(path,'rt',newline='',encoding='utf-8') as stream:
            reader = csv.reader(stream,strict=True)
            header = next(reader,None)
            if header is None:
                raise ValueError('empty file without header')
            if header!=schema:
                raise ValueError('schema mismatch')
            for values in reader:
                stamp = validate(values,len(schema),market,symbol,target)
                count += 1
                low = stamp if low is None or stamp<low else low
                high = stamp if high is None or stamp>high else high
                yield values
            verify_delivery(path,receipt,count,low,high)
    except (ValueError,EOFError,gzip.BadGzipFile,zlib.error,csv.Error) as exc:
        detail = dict(path=str(path),line=max(1,reader.line_num if reader else 0),reason=str(exc) or type(exc).__name__,
                      expected=dict(exchange=market,symbol=symbol),actual=dict(zip(schema[:2],values[:2])))
        if invalid is None:
            raise CsvIdentityError(detail) from exc
        # 損壞點後的未知日期不得被日期索引靜默略過。
        invalid(detail,{})


def read_csv(path, schema, *, invalid=None, receipt=None):
    # 對帳與抽樣沿用同一個讀取器。
    for values in read_rows(path,schema,invalid=invalid,receipt=receipt):
        yield dict(zip(schema,values))


def load_files(paths, side, signatures, read_member):
    # 換版優先於內容損壞，權限、磁碟及 SQLite 故障直接傳遞給上層。
    paths = paths if isinstance(paths,(list,tuple)) else [paths] if paths is not None else []
    result = dict(exists=bool(paths), rows=0, first_us=None, last_us=None, paths=[str(p) for p in paths])
    for path in paths:
        before = signature(path) if signatures is None else signatures[path]
        try:
            count,low,high = read_member(path)
        except CsvIdentityError as exc:
            raise CsvIdentityError(dict(exc.detail,side=side)) from exc
        finally:
            if signature(path)!=before:
                raise ValueError(f'CSV changed during comparison: {path}')
        result['rows'] += count
        if count:
            result['first_us'] = low if result['first_us'] is None else min(low,result['first_us'])
            result['last_us'] = high if result['last_us'] is None else max(high,result['last_us'])
    return result
