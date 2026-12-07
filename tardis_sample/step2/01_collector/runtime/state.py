"""固定 A/B 共用的批次識別與持久狀態檔。"""
import json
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
        yield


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


def new_run_id():
    # UTC 時間和隨機後綴可區分在同一秒建立的批次。
    return utc(time.time_ns() // 1000, '%Y%m%dT%H%M%SZ') + '-' + uuid.uuid4().hex[:8]


def initialize_run(root, config, **metadata):
    # 兩個固定席位共用同一份設定與 run ID，啟動競爭不會覆寫 manifest。
    from ..storage.archive.channels import directory
    from .redundancy import identity
    from .replicas.replica_protocol import RULE_VERSION
    directory(root/'_state')
    expected = identity(config)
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
            publish(path,dict(schema_version=3,archive_layout_version=2,capture_mode='sealed_workers',
                              dedup_rule_version=RULE_VERSION,run_id=new_run_id(),started_us=time.time_ns()//1000,
                              config=config,identity=expected,status='running',outputs=['raw_jsonl'],**metadata))
        publish(root/'_state'/'config.json',config)
