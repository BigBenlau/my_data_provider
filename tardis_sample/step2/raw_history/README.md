# 在 server 盤點和銜接歷史 raw

這個工具獨立於 01～03。從專案的 `tardis_sample/step2` 目錄執行，使用與採集相同的非 root 帳號和 Python 3.10 以上版本。工具直接使用同一份 Git checkout 內的原生事件規則、每日歸檔寫入器及共用讀取器，不用重建 Docker 映像或停用 cron。

## 把全部歷史接到正式入口

在 server 的 `tardis_sample/step2` 目錄以 `mc05427` 執行。第一條 Python 命令盤點五家實體輸入，固定各家的歸檔身分、已驗證上限及保留席位，預設把計畫寫到 `raw_history/output/history-plan.json.gz`。既有計畫可重跑。要納入後來才找到的舊 run，請在預覽和發布命令指定同一個新的 `--plan` 相對檔名。

```bash
git pull --ff-only origin main
python3 -B raw_history consolidate
nice -n 10 python3 -B raw_history consolidate --apply
```

預覽的 `prior_directories` 是歷代舊目錄的檔案長度加總。`stock` 另計入當前正式歸檔及當期 worker。報告分列 raw、每日或逐頻道歸檔、worker JSONL，序號按交易所及歸檔身分解讀。逐筆撮合後，`counts.written` 才是重建範圍內的成品筆數。大型批次可逐家執行，例如在兩條命令中加上 `--exchange okx`。合併進度印在 stderr。

```text
01_collector/output/raw/
  history/<計畫摘要>/<交易所>/
    view.json                  現役 run_id、切點收據、歷史時段及成品筆數
    coverage.json              各批來源、配置差異、時間範圍及 OKX 成交核對
    gaps.jsonl.gz              已知缺口、需覆核的觀測間隔和無法納入的原檔
    daily-coverage.jsonl.gz    各 UTC 接收日、市場、商品及原生頻道的歸檔筆數
    period-001/
      manifest.json
      archive/catalog.sqlite
      archive/YYYY-MM-DD.jsonl.gz
  merged/<交易所>/history      指向上方交易所成品的相對連結
```

每家先讀取舊 raw、可攜歸檔、部分繼承歸檔的額外範圍、退休合併器留下的完整 raw 及已停收席位的封段。完整繼承的來源以收據引用。已知原歸檔來源或同一席位同次交付的副本可以按來源核實。跨獨立輸入沿用第三代的十分鐘原生身分窗口。內容不同的版本及無可靠身分的獨立推送各自保留。未封尾檔案列入報告。可搶救的原始檔若末端 CRC 或序號失敗，整段排除；正式歸檔來源若無法通過收據驗證，該家暫停發布。

第三代採集和日常輪換可在整理期間繼續。工具取足歷史末端的十分鐘比較窗口後，選擇已驗證的現役封段作為切點。先完整寫入、讀回驗證，再按交易所原子發布連結。02 每次釘選一份歷史版本，從最後時段繼續讀現役切點後的正式 seq，簿與 ticker 接續重播。01 的正式序號和每日檔繼續由原合併器寫入。舊歸檔和 worker 原檔保留在原處，含 predecessor 的現役重播仍需讀取被引用的路徑。

同一份計畫可在中斷後再次執行 `--apply`。已完成的交易所重用成品，未完成的交易所從該家輸入重新開始。失敗原因在終端機的 `errors` 及 `history/<計畫摘要>/<交易所>.failed.json`；若已產生缺口明細，同目錄有 `<交易所>.failed-gaps.jsonl.gz`。現役固定入口可繼續供 02 使用。

### 讀取缺口與 OKX 舊來源

```bash
python3 - <<'PY'
import gzip, json
from pathlib import Path
for link in sorted(Path("01_collector/output/raw/merged").glob("*/history")):
    view = json.loads((link/"view.json").read_bytes())
    print(link.parent.name, "歷史筆數", view["counts"]["written"], "切點", view["cut"]["seq"], view["gap_counts"])
    if link.parent.name == "okx":
        report = json.loads((link/"coverage.json").read_bytes())
        for run in report["configuration"]:
            print(run["path"], "當時來源", run["count"], "缺少的現行來源", run["new"], "舊版專有", run["old"])
        print("舊成交核對", report["okx_trades"])
    with gzip.open(link/"gaps.jsonl.gz","rt") as stream:
        for _, line in zip(range(3), stream):
            print(line.rstrip())
PY
```

| 缺口記錄 | 如何解讀 |
|---|---|
| `missing_input_seq`、`unreadable_segment` | 指定 run 或席位的實際缺號或無法核對的原檔，可按檔名追查其他席位。 |
| `merged_native_gap`、`collector_reported_gap` | 原合併器登記的待核對或未覆蓋更新，保留其來源、狀態及可取得的序號。個別席位另記為 `worker_native_gap`。 |
| `between_periods`、`between_run_observations`、`observation_silence` | 兩次實際收訊的時間距離。常態深度需查銜接，稀疏成交和清算可能本來沒有推送。 |
| `depth_chain_to_check` | 兩個保留原文之間出現前序不合，提供位置、原生序號與接收時間供覆核。 |
| `configured_not_observed`、`unsealed_files`、`unfinalized_tail`、`declared_count_mismatch`、`unavailable_input` | 分開標示設定內未觀察到的來源、開放段、結束位置未知、manifest 與實讀數字有差異，以及缺少驗證依據。 |
| `okx_trade_overlap` | 逐筆資料只覆蓋舊聚合的一部分或內容有差異。舊原文附原因保存在歸檔，02 對該重疊只輸出觀察到的逐筆成交。 |

OKX 舊 `trades` 用末筆成交 ID、`count`、成交時間、方向、價格、來源及精確總量比對新 `trades-all`。逐筆全部吻合才移除聚合副本。只有舊側有資料時，02 輸出原有聚合粒度。當時未訂閱的 GRT、指數價或清算無法從其他欄位還原。[OKX 原生協議](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-ws-trades-channel)

### 從同一入口執行 02

以下用 2026-12-03 的 OKX 作例子，輸出目錄須尚未存在。五家可用 `--exchange binance bybit okx coinbase upbit --jobs 2`，並將 `--input` 指向共同父目錄 `01_collector/output/raw/merged`。

```bash
python3 -B 02_normalize_tardis/02_normalize_tardis.py \
  --exchange okx --date 2026-12-03 --input 01_collector/output/raw/merged/okx \
  --output raw_history/output/02-okx-20261203
```

從主機 checkout 執行上述命令即可使用此次讀取器。容器內執行 02 時須使用含此次變更的映像，並掛載完整 raw 目錄樹，以便解析歷史及 predecessor 的相對位置。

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

## 復核歷史斷點與 OKX 來源變更

### Binance BTC、ETH 深度告警

若先要把共同失效和單席降級通報拆到商品與原生頻道，可直接讀正式工作庫。以下只統計通報，數秒至數分鐘的正常市場靜默也可能曾被舊版通報。這個查詢不解壓行情，適合歷史整理仍在執行時使用。

```bash
python3 -B raw_history coverage \
    --from 2026-12-08T18:43:46Z --to 2026-12-09T18:43:46Z
```

`notices_by_symbol` 列各商品合計，`notices_by_feed` 列有通報的市場、商品與頻道。查詢依每筆 `coverage_changes.details.current` 計數；同一來源反覆進入某狀態會累計多次。加 `--symbols BTCUSDT ETHUSDT` 可縮小清單。

在 server 的 `tardis_sample/step2` 執行。以下命令從 `01_collector/output/raw/merged/binance` 讀正式歸檔，以 2026-12-08 至 12-09 的通報為例。工具只讀正式資料，暫存的原生序號索引放在 `raw_history/output`，結束後回收。合併器的登記時間依賴當時積壓量，因此另選較寬的**實際接收時窗**。兩個時窗都包含起點，結尾為排除邊界。

```bash
nice -n 10 python3 -B raw_history depth-gaps \
  --reported-from 2026-12-08T18:43:46Z --reported-to 2026-12-09T18:43:46Z \
  --receive-from 2026-12-08T18:00:00Z --receive-to 2026-12-09T18:50:00Z
```

預設核對 `__merged__` 仍待查或未覆蓋的 BTCUSDT、ETHUSDT 現貨與 USDⓈ-M 期貨深度，加 `--all-reported` 會包含已結案紀錄。用 `--symbols BTCUSDT ETHUSDT SOLUSDT GRTUSDT` 可查四個商品。JSON 的 `feeds` 按市場、商品和原生 channel 計數。沒有選中告警的來源，`raw_ws_rows` 顯示 `null`。`gaps` 逐段列出工作庫的通報狀態、歸檔端點的正式 seq 及接收時間。查核使用本次合併器的歸檔 run 身分，包含收據明確繼承的前批。單筆可直接指定原生更新 ID，此方式也適用於只備份了正式歸檔的目錄。

```bash
nice -n 10 python3 -B raw_history depth-gaps \
  --gap binance-futures/BTCUSDT/depth@0ms 12393182659326 12393184009847 \
  --receive-from 2026-12-09T17:10:00Z --receive-to 2026-12-09T17:50:00Z
```

| 結果 | 在本次正式歸檔範圍能確認的事 |
|---|---|
| `direct_chain` | 兩端的原文及同一商品的完整銜接都存在。期貨按 `pu → u`，現貨按 `[U,u]`。 |
| `joined_fork` | 期貨兩端各自在原文中連到較早的共同前序，也各自連到較晚的共同終點。報告列出兩個錨點。 |
| `missing_endpoint` | 至少一端的更新原文在指定接收窗內找不到。可擴大接收窗再查。 |
| `not_connected_in_window` | 找到兩端，但這個窗內的原文仍無法接通。若疑及窗外或另一個獨立歸檔，須另行核實。 |

工具以已驗證歸檔水位固定一次讀取範圍，每個相關 UTC 日的封段只掃一次，核對 gzip、筆數與摘要；日檔混合多種行情，查整天可能耗時。每 30 秒有進度寫到 stderr。區間未驗證、壞檔或收據不足時會回報錯誤。檢查過程可與採集或歷史整理並行，磁碟繁忙時在 Ubuntu 命令前加 `ionice -c 3` 可降低背景 I/O 優先級。

另可用 `--root 已結案的Binance歸檔` 核對上一代有正式封段收據的日檔。工具要求 manifest 宣告筆數與歸檔終點相符。這類歸檔的 `verified_through_utc` 顯示 `null`，證據範圍由 `through_seq` 指定。端點若附有 `source_session`、`source_slot`、`source_run_id`，可依這些欄位及實際接收時間對照 WebSocket 日誌。

### 盤點斷點及 OKX 來源

在 `tardis_sample/step2` 用執行採集的帳號操作。設定 `INV` 為上一步產生的相對路徑。只帶 `--inventory` 可在另一部電腦分析同一份報告，不需要本機有採集原檔。

```bash
INV=raw_history/output/inventory-20261208T142738-888407Z.json.gz
python3 -B raw_history/audit --inventory "$INV"
```

以下命令需要在原 server 執行。先讀兩端各 8 個封段，清單中的正式 seq 為此次上限。若兩端加起來涵蓋整份輸入則只讀一次。每次寫一份獨立的 `raw_history/output/audit-*.json.gz`。OKX 成交索引只在此輸出目錄暫存，執行結束後回收。

```bash
python3 -B raw_history/audit --inventory "$INV" --segments 8
```

需要更深入的證據時，可分開執行下列命令。第一條核對 Binance 已停收且仍有 .ready 的席位。第二條只讀未正常結案的舊 JSONL。第三條逐段掃讀 OKX 舊檔及正式歸檔，適合離峰執行。若沒有選擇 `--scope` 或 `--exchange` 就使用 `--full`，可能讀取數十億筆。

```bash
python3 -B raw_history/audit --inventory "$INV" --exchange binance --scope workers --full
python3 -B raw_history/audit --inventory "$INV" --scope unfinalized --full
python3 -B raw_history/audit --inventory "$INV" --exchange okx --full
```

- `runs[].sections` 分列實讀範圍、逐來源接收時間、最大靜默、深度前序異常線索。未取樣的中段不計入靜默。壞段回退該段統計並記入 `examples`，繼續檢查後續檔案。讀取或序號失敗時保留報告並回傳非零狀態。先看 `issues`、`partial` 和 `status`，再解讀時間差。只盤點時不會執行原文驗證。
- 預設範圍 `all` 在 server 檢查時另讀各歸檔的 `archive_health`。其中 `merged_sequence_gaps` 是合併器當時登記的逐路待核對及未覆蓋數。記錄各自的 `updated` 和 `reported_seq`，可能晚於本次固定原文上限。空物件表示該份報告未列出異常，`null` 表示沒有這項證據。`incident_rows_all_workers` 可包含已解決及個別席位紀錄，不能當作漏收筆數。
- `settings` 對照當時的正式入口。各批次自己的 `configured` 才是該批宣告的商品和頻道。完整繼承的歸檔只查一次，部分繼承的歸檔與原第一代分開核對，保留席位只從尚存的第一段起算。不同輸入的筆數不能直接相加。
- `boundaries` 的正間隔、負重疊以接收微秒計算，`common_not_observed_both` 代表抽查不足。每一路獨立判讀，安靜、抽樣未出現與深度前序異常均需回查。部分檔、未結案 raw、控制事件、缺少收據的工作檔不會因此取得交付資格。
- `okx_trades` 依 [OKX 成交聚合規則](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-ws-trades-channel) 對照同商品的成交 ID 範圍、時間、價格、方向及總量。缺 count、部分對上、內容不一致、完全對上分開統計。只比較實際讀到的成交，抽樣未遇到對手筆不能證明遺失。舊 `trades` 與 `trades-all` 不可在同一重疊區直接相加，亦不可用末筆 ID 直接刪除舊交易。這個檢查不會改寫採集資料或處理成交取捨。

正式 02 入口是 `01_collector/output/raw/merged/<交易所>`。批次下的同名連結通往 `inputs/<批次>`，提供 A/B 工作區和來源身分。保留仍由 `predecessor` 引用的原始歸檔。歷史重建一律輸出到獨立快照目錄，避免對運行中的日檔、收據或序號回寫。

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

## 複核 2026-12-14 報告的 Binance 與 OKX 深度

在 server 的 `tardis_sample/step2` 執行。以下依 `step2-01-c9g7ox1d` 報告的登記時窗，按當前 `gaps` 尚待核對與未覆蓋的紀錄，核對當時 Binance 28 筆與 OKX 177 筆。若原索引其後重新分類，清單數可不同。舊清單的準確端點也能用 `--gap FEED START_U END_U` 重複指定，這時移除兩個 `--reported-*` 選項。所有時間區間含起點、不含終點。OKX 選擇自交接前開始的接收區間，涵蓋較晚登記的舊資料。核對可能需要數小時，不影響 cron。

```bash
mkdir -p raw_history/output
REPORT=$(mktemp -d raw_history/output/depth-review.XXXXXXXX)
echo "$REPORT"
nice -n 10 python3 -B raw_history depth-gaps \
  --root 01_collector/output/raw/merged/binance --symbols BTCUSDT ETHUSDT SOLUSDT GRTUSDT \
  --reported-from 2026-12-13T18:03:00+08:00 --reported-to 2026-12-14T18:03:00+08:00 \
  --receive-from 2026-12-13T17:00:00+08:00 --receive-to 2026-12-14T18:03:00+08:00 \
  > "$REPORT/binance.json"
nice -n 10 python3 -B raw_history depth-gaps \
  --root 01_collector/output/raw/merged/okx --symbols BTC ETH SOL GRT \
  --reported-from 2026-12-07T22:00:00+08:00 --reported-to 2026-12-14T18:03:00+08:00 \
  --receive-from 2026-12-07T20:00:00+08:00 --receive-to 2026-12-14T18:03:00+08:00 \
  > "$REPORT/okx.json"
```

OKX 的 `books` 取原文 `prevSeqId` 及 `seqId`。只有更新邊可以串連，快照可定位端點。`direct_chain` 有完整路徑，`self_loop` 表示合法的同號更新，`native_reset` 表示有前序的維護重設。`different_epoch` 或 `ambiguous_epoch` 不跨維護世代推論，`missing_endpoint` 表示選定時段未找到端點，`not_connected_in_window` 表示在該範圍內無法證明接通。輸出不改寫正式缺口表，重建後能接續報價也無法補回斷鏈期間缺失的原文。
