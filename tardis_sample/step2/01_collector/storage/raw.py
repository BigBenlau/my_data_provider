"""原生資料共用的精確 JSON 序列化及儲存錯誤。"""
from decimal import Decimal
import json


def json_text(value):
    # 序列化 JSON 內的 Decimal 而不轉 float；完整字面原文另存 raw_message。
    # 遞迴處理原生欄位中的數字、物件與陣列，保留原文內的十進位精度。
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, list):
        return '[' + ','.join(json_text(v) for v in value) + ']'
    if isinstance(value, dict):
        return '{' + ','.join(json.dumps(k, ensure_ascii=False) + ':' + json_text(v)
                              for k, v in value.items()) + '}'
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'))


class StorageError(RuntimeError):
    """資料無法可靠保存時中止該次寫入。"""
