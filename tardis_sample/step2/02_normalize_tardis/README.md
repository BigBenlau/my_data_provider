# 02 離線重播與 Tardis 正規化

日常輸入為 `01_collector/output/raw/merged/<交易所>/`。每個交易所只讀一條跨批次的正式 `seq`，A/B 交接不重設訂單簿與 ticker。從 `archive/catalog.sqlite` 凍結已驗證的序號和接收時間水位，排除未驗證的 raw、worker 及 spool。運行中省略時窗即可重播當下已驗證的前綴。選擇 `--date` 或 `--end-us` 時，確認完成右界後 120 秒的輸入。會重播前置歷史以暖機，來源統計在事件窗前後各加 120 秒，CSV 以 UTC 事件時間分日。[Step2 總覽](../README.md) · [01 採集](../01_collector/README.md)

首次從舊版升級的 `manifest.predecessor` 指向原批次。02 會核對原身分、成員範圍與摘要，依 `archive_ref` 和必要的 `raw_patch` 還原最早原文。保留被引用的舊批次相對位置。固定入口已包括舊前綴及兩側重疊，不再另傳 `--previous-input`。此參數仍適用於兩個獨立的舊版 run。

用 `raw_history consolidate --apply` 發布歷史後，同一 `merged/<交易所>` 入口會釘選 `history/view.json`、各時段身分及 live 切點的 SHA-256。獨立的歷史時段各自暖機，最後一個時段與後續即時封段共用簿及 ticker。報告的 `inputs[].history` 可查重建筆數、live 起訖 seq、來源配置及缺口報告的相對路徑。歷史整理和發布在 host 上執行。[操作與報告](../raw_history/README.md)

可攜的每日或逐頻道歸檔會在建立輸出前核實 `manifest.run_id`。歷史雙盤批次若主盤分卷或目錄不可讀，02 查找已綁定的同 run 冷盤，按成員收據與摘要驗證。成功回讀和確實缺序分別記錄。只有歷史 raw 的輸入會標記 `archive_identity=unverified_raw`。Binance 成交以市場、商品及 ID 對應事件時間、方向、價、量。完全相同的版本只輸出一次，衝突版本各留一列，`trade_id_conflict` 列出兩側 run、seq、值與差異欄位。兩個交接 run 也採用此規則。[歸檔身分](../common/channel_archive.py) · [成交版本](mappers/binance.py)

## 執行正規化

同一個 `--input` 入口支援歷史 raw、schema v3 混合封段、歷史逐市場／頻道歸檔及新版每日混合 JSONL.gz，也支援轉存中的批次。指定交易所 run 根目錄。對新歸檔，02 使用 `archive/catalog.sqlite` 找到已確認的 gzip 成員，核對壓縮摘要，逐行歸併回全 run 的原始 `seq`。UTC 接收日決定 01 的儲存位置，Tardis 事件時間決定 02 的 CSV 日期。單個成員缺失或損壞時，報告會記錄具體歸檔路徑及缺少的序號區間，其他可讀資料繼續重播。固定 A/B 仍運行時，`--date` 需要兩席的已合併邊界都達到目標日末加 120 秒。整批重播可使用已收尾的 `manifest.json` 及完整 `archive/` 備份。[輸入讀取](replay_input.py) · [分卷重播](../common/channel_archive.py)

從 Git 專案根目錄開啟 Bash，設定固定歸檔入口。以下用主機 Python 單獨處理 Bybit。[Python 依賴](../requirements.txt)

```bash
cd tardis_sample/step2
export RUN_ID=merged
export DATA_ROOT="$PWD/01_collector/output/raw/$RUN_ID"
EXCHANGE=bybit
python3 02_normalize_tardis/02_normalize_tardis.py --exchange "$EXCHANGE" \
  --input "$DATA_ROOT/$EXCHANGE" --output "$PWD/02_normalize_tardis/output/$RUN_ID/$EXCHANGE"
```

每家交易所的輸出目錄須尚未存在。同一份原文要再跑一次，請另選輸出目錄。讀取有副盤的歷史批次時，`COLD_ROOT` 可指向該批既有的備份掛載。[歷史歸檔讀取](../common/channel_archive.py)

### 多家並行與時間窗

Binance 可在同一次重播使用多個 CPU。以下命令適用於有 `--binance-workers` 的版本，從 server 的 `tardis_sample/step2/` 執行。`INPUT` 指向 Binance 的 01 run 或多個 Binance run 的父目錄，`OUT` 指向本次新的 Binance 輸出目錄，`DAY` 是 UTC 事件日期。

```bash
python3 02_normalize_tardis/02_normalize_tardis.py \
  --exchange binance --binance-workers 4 --date "$DAY" \
  --input "$INPUT" --output "$OUT"
```

`--binance-workers` 預設 1。設為 2 或以上時，主程序驗證封段與全域序號，按市場及商品分批交給 worker。已有商品筆數收據時先分配流量最大的商品，舊 raw 以實際讀到的批次估計。同一商品的成交、深度、快照及 ticker 固定由同一席位處理。每個 run 結束時可從 `normalization_worker_complete` 查看各席的 raw 筆數及 CSV 列數。增加程序的效益取決於商品流量與讀盤吞吐量。`--date` 仍從 run 起點重建狀態。

五家一起執行時可同時指定 `--jobs 5 --binance-workers 4`。`--jobs` 控制並行交易所數，`--binance-workers` 控制 Binance 額外的商品處理程序數。運行中的 01 合併器應繼續使用該 run 啟動時的程式或容器映像，升級後的 02 可從獨立 checkout 讀取原 run。

從 `tardis_sample/step2` 執行下例，每家只重播一次。程式讀取 `$DATA_ROOT/<交易所>`，各自寫入 `$OUT_ROOT/<交易所>`。省略時間參數會重播固定入口的全部已驗證資料，或指定的已停止舊批次。

```bash
OUT_ROOT="$PWD/02_normalize_tardis/output/${RUN_ID}-full"
python3 02_normalize_tardis/02_normalize_tardis.py \
  --exchange binance bybit okx coinbase upbit --jobs 2 \
  --input "$DATA_ROOT" --output "$OUT_ROOT"
```

若來源分散在多個目錄，可依 `--exchange` 的順序逐一傳入路徑。下例只寫出 2024-01-01 UTC 的事件。

```bash
python3 02_normalize_tardis/02_normalize_tardis.py \
  --exchange binance bybit --input "$DATA_ROOT/binance" "$DATA_ROOT/bybit" \
  --output "$OUT_ROOT-window/binance" "$OUT_ROOT-window/bybit" \
  --start-us 1704067200000000 --end-us 1704153600000000
```

`--jobs` 預設為 2，設為 1 可讓多家依序使用同一份記憶體預算。每家都有獨立程序、成交去重索引及報告。父程序在所有工作結束後輸出各家的狀態，若有工作失敗會傳回非零結束碼。

### 升級交接後合併兩個 run

將已停止的舊 run 傳給 `--previous-input`，接手的新 run 傳給 `--input`。兩者皆指向含 `manifest.json` 的交易所目錄。兩個 run 各讀一次 raw，各用自己的快照、ticker 狀態和成交索引。採集已停止時，省略時間參數即可處理全部歷史，也可選用 `--start-us`／`--end-us` 限定輸出。接手的 A/B 批次仍在採集時，使用 `--date` 選擇已結束的 UTC 事件日，讀取啟動重播時已封存的分段。

02 依交易所、市場、商品、表格和 UTC 日合併 CSV。事件時間相同時，逐欄比較正規化結果，僅略過 `local_timestamp` 的差異。相同列跨 run 一對一配對，保留舊列原有的接收時間。例如舊 run 有兩筆相同清算、新 run 有三筆，合併後有三筆。任一側獨有的列、同時間不同成交 ID、不同價量或不同 ticker 狀態都保留。對以本機接收時間代替事件時間的行情，兩邊映射出的 `timestamp` 若不同，兩列都會保留。

每份每日 CSV 的比對範圍取自實際輸出列的事件時間。交集內按事件時間排列，同時間依舊 run、新 run 和各自的出現順序寫出。交集外保留各來源的列序。新 run 的 CSV 在輸出目錄內暫存，只有當前處理檔案的交集需要磁碟比對索引。逐檔完成後釋放工作檔案。

`normalization_report.json` 的 `run_merge` 記錄兩個來源路徑和各自讀入的 raw 筆數。`previous_rows`、`current_rows` 是各自正規化後的列數，`matched_rows` 是配對省下的列數，`output_rows = previous_rows + current_rows - matched_rows`。來源缺段與損壞紀錄另見 `recovery_warnings`。

從 Step2 目錄執行，將 `PREVIOUS` 和 `CURRENT` 指向兩批的共同父目錄。以下處理五家，各自保留完整的來源與重疊範圍。

```bash
PREVIOUS="$PWD/01_collector/output/raw/<前批>"
CURRENT="$PWD/01_collector/output/raw/<後批>"
DEST="$PWD/02_normalize_tardis/output/<新輸出目錄>"
for ex in binance bybit okx coinbase upbit; do
  python3 02_normalize_tardis/02_normalize_tardis.py --exchange "$ex" \
    --previous-input "$PREVIOUS/$ex" --input "$CURRENT/$ex" --output "$DEST/$ex" || break
done
```

### 採集期間處理前一天

`--batch NAME --date DAY` 寫入 `output/NAME/daily/DAY/<family>`，每個版本使用新名稱。指定 `--output PATH` 仍沿用原目錄，03 以 `--ours PATH` 讀取。事件右界預設選第一份滿足 120 秒接收餘量的收據，`--as-of latest` 主動補入遲到資料，`--as-of-seq N` 在單一連續歸檔釘選正式序號。詳見[契約與驗收](../review/ACCEPTANCE.md)。

在 `tardis_sample/step2` 下執行。選擇交易所即可。下例會寫出前一個 **UTC 事件日** 的 Tardis CSV。

```bash
RUN_ID=merged
EXCHANGE=binance
DAY=$(python3 -c 'from datetime import datetime, timedelta, timezone; print(datetime.now(timezone.utc).date() - timedelta(days=1))')
python3 02_normalize_tardis/02_normalize_tardis.py --exchange "$EXCHANGE" --date "$DAY" \
  --input "01_collector/output/raw/$RUN_ID/$EXCHANGE" \
  --batch "replay-$DAY"
```

02 會在啟動時固定已封存的末筆 `seq`，記錄在 `normalization_report.json` 的 `inputs[].sealed_through_seq`。它從歸檔起點重播到該序號，使用午夜前的快照、深度及 ticker 狀態，只輸出指定事件日。耗時取決於要預熱的歷史長度。`--input` 請指定交易所批次根目錄，以便讀取跨日歸檔。01 原生 JSONL 的分日依接收時間，因此午夜附近同一筆成交可落在不同的 01 和 02 日期。

稍後才封存、但事件時間屬於該日的行情，可在新輸出目錄重跑以納入。執行期間的即時批次支援已過去的 UTC 日期；若尚有該日期範圍的開放分段，等封段後再執行。`--date` 與 `--start-us`／`--end-us` 擇一使用。

### 使用 Docker 處理多家交易所

使用當前採集批次的共用映像，唯讀掛載完整 raw 根目錄，讓首次升級前的歷史引用仍可解析。若已處理部分交易所，可只列出其餘待處理的名稱。[共用映像建置步驟](../01_collector/deploy/DOCKER_DEPLOYMENT.md#啟動)

```bash
RAW="$PWD/01_collector/output/raw"
BATCH="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["path"])' "$RAW/.active-run.json")"
IMAGE="$(python3 -c 'import json,sys; r=json.load(open(sys.argv[1])); print(r.get("image") or r["project"]+"-collector")' "$BATCH/release.json")"
OUT_ROOT="$PWD/02_normalize_tardis/output/${RUN_ID}-docker"
mkdir -p "$OUT_ROOT"
docker run --rm --network none \
  --mount "type=bind,source=$RAW,target=/input,readonly" \
  --mount "type=bind,source=$OUT_ROOT,target=/output" \
  "$IMAGE" python /app/step2/02_normalize_tardis/02_normalize_tardis.py \
  --exchange binance bybit okx coinbase upbit --jobs 2 --input /input/merged --output /output
```

各家分別使用 named volume 時，將各掛載點設為 `/input/merged/binance`、`/input/merged/bybit` 等，使各目錄都能找到對應的 manifest。讀取歷史跨盤備份時，在 `docker run` 加入 `--mount "type=bind,source=$COLD_ROOT,target=/cold,readonly" -e COLD_ROOT=/cold`。

## 各交易所的輸出

| `--exchange` | 資料類型 |
|---|---|
| `binance` | 現貨及期貨皆有 trades、quotes、book_ticker。期貨另有 derivative_ticker、liquidations。 |
| `bybit` | 現貨及線性永續皆有 trades、quotes、book_ticker。永續另有 derivative_ticker、liquidations。 |
| `okx` | 現貨及永續皆有 trades、quotes、book_ticker。新版採集以 trades-all 提供逐筆成交。永續另有 liquidations 及含 index_price 的 derivative_ticker。舊 run 的 trades 按原有聚合粒度重播，未採集的欄位或清算無法回填。 |
| `coinbase` | matches、level2_batch、ticker 分別產生 trades、quotes、book_ticker。level2_batch 的合批會影響可觀察的報價變更次數。 |
| `upbit` | trade 產生 trades，orderbook 的完整快照產生 quotes。 |

Binance 以 REST 深度快照銜接 WS 深度增量。若前序晚抵達，先保留超前增量，再以現貨 U/u 或期貨 pu 接回；無法銜接時由後續快照恢復。Bybit、OKX 和 Coinbase 各自區分原生最優買賣報價與由 L2 推導的 quotes。依預設四個商品採集 Binance 現貨及期貨，每個事件日期可對應 32 組 Tardis CSV。各家的原生欄位、成交方向、時間與快照規則見 [交易所 mapper](mappers/) 及 [上游原碼核對紀錄](reference/README.md)。

## 事件日、延遲與來源覆蓋

運行中的固定 A/B 批次可使用 `--date`，也可指定有結束時間的事件窗。當兩席的持久合併水位都達到結束時間加 120 秒，02 固定已封的序號上限。兩分鐘用於等待收訊，整個固定前綴仍按原始 seq 預熱。已停止的 run 可直接全量或分窗重播。舊 supervisor 的 `live_coverage=legacy_sealed_prefix` 只證明當次已封前綴。01 的原文依 UTC 接收日，02 的 Tardis CSV 依映射後事件日，另保留原接收時間。

當日或日內重播若讀到超過等待期的較早事件，會用同一批輸入及封段上限重算受影響日期。多個修訂日共用一次額外完整重播，分日計算時間範圍、接收餘量、交接統計及收據。日內修訂只到本次截止時刻，成功後才在本次輸出發布 `revisions/YYYY-MM-DD/`，原批次仍可追溯。`late_event_days` 與 `revisions` 記錄受影響日期。報告的 `inputs[].expected_sources` 記下當次商品與原生 channel，`raw_source_counts` 依接收日計算原文，`receive_time_fallbacks` 記錄已知以接收時鐘定時的列。

Coinbase 的 `level2_batch` 按原始 `source_session` 各自建簿。每商品最多六份來源簿常駐記憶體，更久未使用的來源連同價量精度、更新序號及有效時間寫入當次重播的 SQLite 暫存表。後續增量及待接佇列從同一入口恢復來源簿。遇到來源缺口或獨立 run 邊界會同步失效。結束重播時關閉工作庫並回收暫存資料。

固定入口按實際目錄與 `run_id` 重播。Binance 首次獨立起算時，切換會等待舊目錄的重播結束。若切換剛好發生在取得目錄和核對身分之間，重播會拒絕混讀，請以新的輸出目錄再執行。以後正常換批沿用正式歸檔，無須重置簿。

Bybit 的兩路深度先按原 seq 串流寫入磁碟暫存，逐商品、頻道與 session 處理。順序正常時沿用 seq，發現倒序時依原生時間及更新 ID 重放。磁碟空間取決於該 run 的原生深度量。Binance、OKX 及 Coinbase 的待接深度增量也有各自的銜接條件。快照或缺環到達後依原生條件銜接，缺起點、跨 session 或被更新快照覆蓋的範圍寫入警告。熱盤成員讀取失敗時，02 會查已綁定、同 run 且收據相符的冷盤成員，按摘要驗證成功後記錄 `recovered_from_cold`。已知遺失的歸檔成員只重置其市場、商品、原生頻道所依賴的狀態；舊目錄缺少商品明細時按頻道處理，無法辨認來源的缺口則重新暖機。

## 時間窗與復原

`--start-us` 包含起點，`--end-us` 排除終點，兩者皆為事件時間的 epoch 微秒，亦可只提供單邊。時間窗篩選寫出的列，完整輸入仍按提交順序讀取，以便預熱行情並處理遲到事件。

缺少 JSONL 分段、序號有洞、解壓失敗、壞行或缺少必要欄位時，程式會寫出 `event=normalization_warning` 並繼續讀可用資料。警告列出已知的 run、檔案、行號、欄位或首尾序號。未知範圍的缺口會清掉該 run 的簿與 ticker，之後的深度增量須重新接上快照；已見成交仍可跨缺口判重。全部警告保存在該交易所的 `normalization_report.json`，狀態為 `completed_with_warnings`。已停止但未正常封存的程序仍使用 `--recover`，主管批次的開放尾段依已提交末序號讀取。

### 長批次記憶體

JSONL 與 gzip JSONL 逐行解碼。每 `--batch-size` 筆（預設 4096）提交成交索引和逐檔統計，批次之間保留有效行情狀態。CSV 同時最多開啟 40 個檔案，最多快取 128 組市場、商品與日期。歷史日期統計、警告和批次清單暫存在磁碟，CLI 串流產生最後的報告。Python 呼叫 `replay()` 預設會載入完整回傳報告，需要精簡結果可用 `result='compact'`。

Binance 每個市場與商品最近 20,000 筆合併深度更新存於磁碟環形索引，快照接合時依序解碼所需原文。記憶體仍與同時工作的交易所、活躍商品及即時訂單簿深度有關。跨 run 清除行情狀態，每家程序退出時回收其記憶體。

## 輸出與品質報告

每家的輸出路徑為 `<output>/<市場>/<類型>/<UTC 日期>_<商品>.csv`。例如 Bybit 現貨成交位於 `bybit-spot/trades/2026-11-25_BTCUSDT.csv`。舊版的 `output/02_tardis/` 對應目前的 `02_normalize_tardis/output/`。

先查看 `<output>/normalization_report.json`。`status=complete` 表示重播完成。用 `rows`、`timestamp_ranges` 核對輸出筆數及時間範圍，再從 `inputs[].health`、`source_limitations`、`mapper_issues` 與 `recovery_warnings` 判斷來源缺失及復原狀況。`mapper_reference` 記錄上游 commit 與本地程式雜湊，供日後重現結果。

警告超過 1,000 筆時，`recovery_warnings` 保留前 100 筆。需連同報告、CSV 和完整的 `recovery_warnings.jsonl` 一起傳送。`warning_detail` 列明筆數、原因與檔案摘要。`csv_receipts` 保留每份 CSV 的版本、路徑、筆數、時間界線、位元組數和 SHA-256，含只有表頭的檔案。

與 Tardis 參考資料比對時，將這家交易所的輸出根目錄傳給 03 的 `--ours`，並選擇雙方重疊的 UTC 時間窗。[03 對帳指令](../RUN_01_02.md#使用-03-對帳)
