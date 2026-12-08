# 在 server 盤點和銜接歷史 raw

這個工具獨立於 01～03。從專案的 `tardis_sample/step2` 目錄執行，使用與採集相同的非 root 帳號和 Python 3.10 以上版本。工具直接使用同一份 Git checkout 內的原生事件規則、每日歸檔寫入器及共用讀取器，不用重建 Docker 映像或停用 cron。

## 先在 server 產生盤點報告

```bash
git pull --ff-only
python3 -B raw_history scan --edges --report
```

預設檢查 `01_collector/output/raw/`，包含各代批次、`merged`、`fresh-*`、`preserved-*` 和 worker 目錄。可在 `scan` 後加 `--root 其他相對目錄` 指定備份。工具不寫入來源、不呼叫 Docker，也不打開採集中的 `merge.sqlite`。只把報告存入 `raw_history/output/inventory-*.json.gz`，檔名會印在終端機。報告包含相對路徑、批次身分、商品、頻道、收據、檔案大小、首尾統計和磁碟剩餘空間，不收錄行情原文、代理或 API 設定。

| 結果 | 可以確認的內容 |
|---|---|
| `metadata` | 核對 manifest、目錄身分、收據範圍及歸檔檔案大小。原始檔沒有收據時只列宣告筆數。 |
| `edges` | 另讀首尾封段，列出原始 seq、UTC 接收時間和這兩段內出現的各路來源。兩端同屬一段時只讀一次。 |
| `verified` | 已逐筆核對整個可讀範圍、原有筆數、序號及可用 SHA-256。此結果無法證明上游行情全部收齊。 |
| `use_archive` | worker 所在批次。以 `archive_id` 查 `read_from`，不得與正式歸檔再次合併。 |
| `unavailable` | 缺檔、權限、身分不符、未封尾或找不到原文等問題。原因在 `error`，其餘目錄繼續盤點。 |

- 只要快速清單可用 `python3 -B raw_history scan`。要取得標準輸出的 JSON 可加 `--json`。
- `--edges` 不驗證中間所有段。舊版按頻道交錯分檔若無法用名稱定位首尾，會提示改用 `--verify`。完整掃描可限制在一個交易所目錄，例如 `python3 -B raw_history scan --root 01_collector/output/raw/merged/bybit --verify --report`。大型歸檔建議離峰逐家執行。轉檔本身會全量核對，不必先重複跑一次完整掃描。
- `boundaries[].distance_us` 是右批首筆接收時間減左批末筆接收時間。負值代表接收區間重疊，正值只表示兩筆間隔。`feed_distance_us` 按市場、商品和頻道分列，`null` 表示抽查的兩側中有一側沒遇到該來源。首尾數據無法證明每一路序號連續。時鐘倒退也可能影響此數值。
- `predecessor.included_through` 依前綴和結案收據判定。`unconfirmed_tail_records` 表示尚無證據已納入新歸檔的舊序號數，當中可能有副本。`ready`、`partial` 和 `workers` 顯示另一類仍在原始工作區的資料，不能把它們加入正式筆數。先保留原目錄和所有引用。
- 若舊批已完整納入新歸檔，直接把新歸檔給 02。只有需要獨立搬移、轉換舊格式或銜接不同歸檔時才需要 `build`。不要把整個 raw 根目錄當成單批。

## 確認兩個實體輸入後才轉換

以下 Bash 範例互動讀取盤點核準的兩個相對目錄。可以用交易所目錄或其批次父目錄。單批轉檔只傳一個輸入。先以 `--dry-run` 看清楚來源、驗證上限和預計分段。

```bash
read -r -p '交易所名稱 ' EX
read -r -p '第一份歸檔相對路徑 ' LEFT
read -r -p '第二份歸檔相對路徑 ' RIGHT
OUT="raw_history/output/replay-$(date -u +%Y%m%dT%H%M%SZ)/$EX"
ARGS=(--exchange "$EX" --input "$LEFT" "$RIGHT" --output "$OUT")
python3 -B raw_history build "${ARGS[@]}" --dry-run
```

確定有空間另存一份完整歸檔和暫存索引後，在同一個 Bash 工作階段執行。輸出路徑必須尚未存在，禁止使用 01、02、03 內的目錄。

```bash
python3 -B raw_history build "${ARGS[@]}" &&
python3 -B 02_normalize_tardis/02_normalize_tardis.py \
    --exchange "$EX" --input "$OUT" --output "$OUT-csv"
```

### 如何處理斷點

1. 讀取時固定實體目錄及已驗證的序號上限。第三代持續採集時也可轉出靜態快照，之後新增的行情不會自動更新進快照。未結案的舊版歸檔須明確加 `--verified-prefix` 才允許讀已完成的前綴。未驗證的 worker 原檔、spool、孤立尾檔與 `.part` 一律保留在原處。缺必要收據、批次身分不合、序號或原文摘要錯誤都會停止發布。
2. 兩側完整按原 seq 讀取，各預讀一列，再按接收時間交錯。相同時間按輸入次序判定。時鐘倒退只約束排序鍵，保留原接收時間。無須指定中點。完全繼承的前批不二次計入，部分繼承而無法證明其餘副本歸屬時拒絕把兩份直接相加。
3. 沿用第三代十分鐘副本比較及交易所原生識別規則。Binance 現貨和期貨 trade 只忽略 `data.E` 的差異。不同內容版本、無可靠 ID 的原文及不同 REST 請求都保留，批次按成員比對。純控制事件只計數。舊版未保存的來源身分、缺失行情或先前已經刪除的內容無法逆推。
4. 預設接收區間重疊或相距不超過十分鐘時在同一個 run 交錯處理。更遠的獨立時段寫成同一入口下的 `period-001/`、`period-002/` 等子目錄，讓 02 在斷點重新建立訂單簿與 ticker。十分鐘是沿用副本窗口的分段選擇，不代表較短的間隔沒有缺口。各時段完整重播可直接使用上面的共同父目錄。若指定 `--date` 或 `--end-us`，請直接指定涵蓋該日及接收緩衝的時段，02 會核對其已驗證時間上限。
5. 以 UTC 接收日建立 `archive/YYYY-MM-DD.jsonl.gz`、`archive/catalog.sqlite`、`manifest.json` 和 `_state/verified.json`。引用的舊原文會實際還原。讀回檢驗後才整個目錄發布。`history.json` 記錄收支筆數、重疊、衝突、逐路首末時間、輸入索引及來源，列內 `history_input` 從零開始，`history_seq` 為這次輸入原序號。每個時段有自己的新 run_id 和從 1 開始的正式 seq，格式與第三代重播相容，不保證舊檔位元組或採集完整度相同。02 會保留品質待核對狀態。

## 固定測試

```bash
python3 -B -m unittest discover -s raw_history/tests
```
