# 02 Tardis 正規化工作指引

目標是從 01 已保存的原文，按提交順序重播出可追溯、可重現的 Tardis CSV。每列依 **UTC 事件日** 寫入 `<輸出根>/<市場>/<channel>/<日期>_<商品>.csv`。重播完成後，03 應能從報告追查每個輸出所用的 run、時間窗與 mapper 版本。[階段規則](../AGENTS.md) · [操作說明](README.md) · [CSV 欄位定義](../common/__init__.py)

## 選輸入與時間窗

| server 上的情況 | 做法與必查證據 |
|---|---|
| 一個已停止並排空的 run | `--input` 指向含 `manifest.json` 的交易所目錄。可整批重播，也可用 `--date`，或用 `--start-us`、`--end-us` 指定含起點、不含終點的事件時間窗。 |
| 01 仍在運行 | 固定 A/B 以兩席合併水位達到事件窗結束加 120 秒才發布。可指定 `--date` 或帶 `--end-us` 的時窗，`inputs[].sealed_through_seq` 固定本次前綴。舊 supervisor 以 `live_coverage=legacy_sealed_prefix` 記錄實際已封的證據；仍有落在接收窗的開放段時，等封段後再跑。同 run 的較晚修訂必須用同一組凍結來源核對。[即時窗口檢查](../common/segments.py) |
| 兩個先後相接的 run | 將同交易所的 run 放在同一輸入根下，或在 `_inputs/<交易所>/<run_id>` 建立直接指回各 01 run 的連結。核對每個連結解析後的 manifest、市場、`started_us`、`capture_end_us_exclusive` 與 `finalized_us`。舊版僅在兩席停機標記與已提交游標吻合時可還原停收右界，其餘沿用 manifest 的 `ended_us`。普通多 run 模式按開始時間排序並拒絕採集區間重疊，跨 run 重置簿與 ticker。 |
| 升級交接有重疊 | 支援交接的版本用 `--previous-input` 指定較早且已停止的 run，`--input` 指定接手的 run，兩者各有 manifest。兩邊獨立重播，重疊 CSV 內除 `local_timestamp` 外相同的列按次數一對一配對，保留舊列的接收時間。查 `run_merge` 的 `output_rows = previous_rows + current_rows - matched_rows`。舊 OKX 聚合成交與新逐筆成交可能同時保留，重疊期的成交量須另核對。`75d910ba` 的 CLI 尚無 `--previous-input`，給 server 指令前先對應其 checkout。[參數與路徑](replay_cli.py) · [合併實作](handover.py) |

每次輸出選新的目錄。每個日期的 `_inputs` 都應直接解析到原始 01，即使其他日期的 02 sample 移走也能獨立重播。輸入為批次根或該交易所的多 run 父目錄，不能只給目標日的 `raw/YYYY-MM-DD`，因為前一日的快照、簿與 ticker 可能影響午夜後首列。冷盤資料須可讀，缺段及恢復情形記入報告。[輸入與缺段處理](replay_input.py) · [重播計畫](replay_report.py)

以下命令從 server 的 `tardis_sample/step2/` 執行。先設定 `DAY` 為 UTC 日期，`INPUT_ROOT` 為五家交易所的共同父目錄，`OUT_ROOT` 為本次輸出父目錄，各交易所目的目錄須尚未存在。單家執行時，請將該家的目錄直接傳給 `--input` 和 `--output`。

```bash
python3 02_normalize_tardis/02_normalize_tardis.py \
  --exchange binance bybit okx coinbase upbit --jobs 5 \
  --date "${DAY:?請先設定 UTC 日期}" --input "${INPUT_ROOT:?請先設定輸入父目錄}" \
  --output "${OUT_ROOT:?請先設定本次輸出父目錄}"
```

## 改 mapper 前固定核對

1. **固定上游依據。** 修改映射、時間、欄位、排序、去重、快照或其他會改變 02 輸出的共用邏輯前，按父層規則當次重新讀取 GitHub。同一 commit 核對對應交易所 mapper、Binance 基準與 `mapper.ts`。涉及 quotes 再核對 `booksnapshot.ts` 及 `orderbook.ts`。在核對紀錄寫明日期、完整 SHA、永久連結、原碼 SHA-256、本地實作及有意保留的差異。離線重播本身只讀本地資料。[完整規則](../AGENTS.md) · [上游核對紀錄](reference/README.md)
2. **欄位與時鐘。** 依原生單位換成微秒，分清交易所 `timestamp` 與 `local_timestamp`。核對空值、零、成交方向、數量單位與十進位價量。Binance 現貨 `bookTicker` 無 E 時以本機接收時間作事件時間，兩邊可能觀察到相同價量卻有不同時間。
3. **簿與觸發。** 原生一檔產生 `book_ticker`，深度簿的最佳買賣價量變動產生 `quotes`。Binance 追快照與 `U/u` 或 `pu` 接合，Bybit 區分一檔與 50 檔，OKX 查 `prevSeqId/seqId`。Coinbase 的 `level2_batch` 按來源 session 各自建簿，Upbit 用完整快照。對 `derivative_ticker` 逐欄查來源、首次有值、欄位變動與重置時機。[交易所 mappers](mappers/)
4. **用原文身分判定重複。** Coinbase 原生一檔只在合併來源已標記 `rolling_statistics_variant`、且近期已見同原生序號、有效事件時間與四個最佳價量時略過副本，查 `duplicate_coinbase_ticker_variants`。無可靠 ID 的清算可出現兩筆價量時間相同的真實事件，保留可區分的原生證據與次數。[Coinbase 規則](mappers/coinbase.py)
5. **區分新舊採集能力。** OKX 舊 `trades` 保留聚合粒度。新 `trades-all` 才提供逐筆資料。新永續指數價來自 `index-tickers`，快取後隨後續 ticker 帶出。清算來自 `liquidation-orders`。重播沒有這些來源的舊 run 時，空欄或只有表頭的清算檔應標明來源限制。[OKX 規則](mappers/okx.py)

## 交付給 03 前

- 查看每家的 `normalization_report.json`。核對 `status`、`data_quality`、`inputs`／封段上限、`rows`、`timestamp_ranges`、`mapper_issues`、`source_limitations`、`recovery_warnings` 及 `mapper_reference`。把封段可讀、重播完成與來源覆蓋分別說明。
- 解讀 INFO 時以程式條件為準。`normalization_progress` 在該 run 每消費 100,000 筆 raw 時印一次。日期篩選在映射後，預熱時會看到 `raw_records` 增長而 `csv_rows=0`。用 `normalization_run_complete` 判讀單一 run 結束，用 `normalization_finished` 的狀態及最終報告判讀整家結果。[重播與日誌](normalization.py)
- 修改後先用固定原文驗證，再以同一組 raw、封段上限、事件窗和參考 CSV 對比修正前後，保留舊輸出。若改的是 01 的訂閱來源，改用新來源已生效的共同時段驗收。從 `step2/` 可執行下列離線回歸。[03 驗收規則](../03_compare/agent.md)

```bash
python3 -m unittest discover -s tests -p 'test_normalize_markets.py'
python3 -m unittest discover -s 02_normalize_tardis/tests
```
