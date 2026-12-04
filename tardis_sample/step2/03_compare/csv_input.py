"""共用 CSV 串流、檔案身分與版本檢查。"""
import csv
import gzip

from .event_window import CsvIdentityError, signature


def read_rows(path, schema, *, invalid=None):
    # 表頭已固定欄位位置，讀取器可以直接使用列陣列。
    opener = gzip.open if path.name.endswith('.gz') else open
    with opener(path, 'rt', newline='') as stream:
        reader = csv.reader(stream)
        header = next(reader, None)
        if header is None:
            return
        if header != schema:
            raise ValueError(f'schema mismatch: {path}')
        market = path.parent.parent.name
        symbol = path.name.removesuffix('.gz').removesuffix('.csv').split('_', 1)[1]
        width = len(schema)
        for values in reader:
            if not values:
                continue
            if len(values) < width:
                values.extend([None] * (width - len(values)))
            if values[0] == market and values[1] == symbol:
                yield values
                continue
            detail = dict(path=str(path), line=reader.line_num, expected=dict(exchange=market, symbol=symbol),
                          actual=dict(exchange=values[0], symbol=values[1]))
            if invalid is None:
                raise CsvIdentityError(detail)
            invalid(detail, dict(zip(schema, values)))


def read_csv(path, schema, *, invalid=None):
    # 其他 channel、事件日索引與差異匯出沿用具名欄位。
    for values in read_rows(path, schema, invalid=invalid):
        row = dict(zip(schema, values))
        if len(values) > len(schema):
            row[None] = values[len(schema):]
        yield row


def load_files(paths, side, signatures, read_member):
    # 同側的所有實體檔共用計數器，每份檔都核對讀取前後的版本。
    paths = paths if isinstance(paths, (list, tuple)) else [paths] if paths is not None else []
    result = dict(exists=bool(paths), rows=0, first_us=None, last_us=None, paths=[str(p) for p in paths])
    for path in paths:
        before = signature(path) if signatures is None else signatures[path]
        try:
            count, low, high = read_member(path)
        except CsvIdentityError as exc:
            raise CsvIdentityError(dict(exc.detail, side=side)) from exc
        if signature(path) != before:
            raise ValueError(f'CSV changed during comparison: {path}')
        result['rows'] += count
        if count:
            result['first_us'] = low if result['first_us'] is None else min(low, result['first_us'])
            result['last_us'] = high if result['last_us'] is None else max(high, result['last_us'])
    return result
