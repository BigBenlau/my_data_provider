"""固定 A/B 共用的批次識別與持久狀態檔。"""
import json
import os
from contextlib import contextmanager
import fcntl
import time
import uuid
from common import atomic_json, utc
from ..storage.archive.retention import sync_directory


@contextmanager
def exclusive(path, wait=False, shared=False):
    # 啟動、收集、合併及結案回收共用同一套檔案鎖。
    with path.open('a') as lock:
        mode = fcntl.LOCK_SH if shared else fcntl.LOCK_EX
        fcntl.flock(lock, mode | (0 if wait else fcntl.LOCK_NB))
        yield lock


def read(path):
    # 缺檔表示狀態尚未建立；損壞的決策檔必須明確報錯。
    # 回傳解析後的狀態物件，呼叫端可以空物件處理首次啟動。
    try:
        return json.loads(path.read_text())
    except FileNotFoundError:
        return {}


def publish(path, value):
    # 決策與序號必須同樣耐久，確保主機重啟後只有一位正式寫入者。
    # 原子替換 JSON 後同步父目錄，使改名也能在斷電後保留。
    atomic_json(path, value)
    sync_directory(path.parent)


DEPLOYMENT_PATHS = ('path','old','new','merged','previous','target')


def read_deployment(path):
    # 部署路徑以紀錄所在目錄為基準，舊紀錄中的絕對路徑仍可讀取。
    data = read(path)
    for key in DEPLOYMENT_PATHS:
        if data.get(key):
            data[key] = str((path.parent / data[key]).resolve())
    return data


def publish_deployment(path, data):
    # 只轉換部署紀錄的路徑欄位，不改動執行中的批次物件或來源設定。
    fields = {k:os.path.relpath(data[k],path.parent) for k in DEPLOYMENT_PATHS if data.get(k)}
    publish(path,dict(data,**fields))


def new_run_id():
    # UTC 時間和隨機後綴可區分在同一秒建立的批次。
    return utc(time.time_ns() // 1000, '%Y%m%dT%H%M%SZ') + '-' + uuid.uuid4().hex[:8]


def initialize_run(root, config, *, image_code=None, previous=None, **metadata):
    # 兩個固定席位共用同一份設定與 run ID，啟動競爭不會覆寫 manifest。
    from ..storage.archive.channels import directory
    from .redundancy import identity
    from .replicas.replica_protocol import RULE_VERSION
    directory(root/'_state')
    expected = identity(config)
    # 僅主機預建批次時可指定已核對的映像版本。容器啟動仍自行計算完整身分。
    if image_code is not None:
        expected['code_hash'] = image_code
    with exclusive(root/'_state'/'capture-init.lock',wait=True):
        path = root/'manifest.json'
        if path.exists():
            value = read(path)
            if (value.get('capture_mode') != 'sealed_workers' or value.get('archive_layout_version') != 2
                    or value.get('identity') != expected):
                raise ValueError('incompatible capture run; select a new output directory')
            if value['status'] != 'running':
                raise ValueError('capture run finalized; select a new output directory')
        else:
            rid = new_run_id()
            if previous is not None:
                # 新版本首批沿用單一識別，讓前一代合併器也能安全接手回退。
                metadata['cohort_id'] = rid
                if previous.get('archive_id') and previous.get('identity')==expected:
                    rid = previous['run_id']
                    metadata['run_started_us'] = previous.get('run_started_us',previous['started_us'])
            publish(path,dict(schema_version=3,archive_layout_version=2,capture_mode='sealed_workers',
                              dedup_rule_version=RULE_VERSION,run_id=rid,started_us=time.time_ns()//1000,
                              config=config,identity=expected,status='running',outputs=['raw_jsonl'],**metadata))
        publish(root/'_state'/'config.json',config)
