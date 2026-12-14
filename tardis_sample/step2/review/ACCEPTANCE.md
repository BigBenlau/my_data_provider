# Step2 離線驗收

所有指令從 `tardis_sample/step2/` 執行。Python 須能匯入現有 aiohttp，採集模擬使用本機回環。測試會拒絕覆寫既有驗收目錄。完整資料放在本機 `evidence/refactor-8e7bdfb/`，其中 base 包含原測試完整日誌和上游版本證據，up1 等目錄保存每次連線結果。程式庫保留 [凍結清單](baseline.json)、[修改前觀察](observations.json) 及每批去除執行路徑的 JSON。

```bash
python3 -B tests/verify_step2.py --batch 2 --output evidence/check-02
```

驗收入口執行 01 plan、三組 unittest、八組重現、真實 Binance 三分鐘歸檔的單程序與多程序重播及 03 本機對照。每個階段的命令、耗時、CPU、RSS 及結束碼存入 summary.json，另存標準輸出和完整日誌。輸入依基準相對路徑取得，缺少受控樣本不得跳過。每次都重新驗證原始檔與全部 CSV。五家固定事件測試由 [獨立原文與欄位預期](../tests/test_market_matrix.py) 驗證，並未宣稱與實際 Tardis 資料逐列相同。

## 第一批

[299 項通過](results/batch1.json)。01 的已匯合證據另外發出受控的保護快照，沿用出口配額。02 保留率先建立的連續鏈，若共同後繼所有價位相同才釋放暫扣列。遇第三條無法分辨的鏈、證據超限或衝突則停止該簿。對照及分岔組均為五列，次檔不一致拒發。排程器以各連線的暫存白名單約束一般輪詢、暖機、OI 轉移，持久配額與租約仍由出口共享。舊席不再發送 ETH 請求。

## 第二批

普通輸入按半開區間驗證。相接可重播，一微秒交集、前一批無可信末端或重疊的運行中歸檔拒絕。明確交接用 `--previous-input`。兩個既有多 run 去重樣例補上原先省略的非重疊接收時間與右界，保留對成交去重、表頭淘汰和空批次的驗證。缺檔抽樣測試補齊清算的方向和數量，原本只帶價格的情形獨立驗證為損壞。

03 以事件日、市場、類型和商品追蹤修訂。檔頭、欄寬、時間、有限價量、成交 ID、交易方向、gzip 尾及 02 報告的全檔筆數和時界逐一驗證。可定位錯誤隔離為 `invalid_input`，作業系統、SQLite 或換版錯誤禁止發布。正式驗收可加 `--strict`，有缺檔、未定覆蓋、未匹配事件、無效輸入或未完成修訂時保存診斷再退出 2。完整匯出與抽樣沿用同一個驗證器。

[第二批 305 項通過](results/batch2.json)。與第一批相同，三分鐘的 32 份 CSV 都與凍結摘要相同。

## 第三批

### 可攜交付契約 v1

| 所在位置 | 應驗證的內容 |
|---|---|
| 01 archive/catalog.sqlite | 沿用 identity、sources、members、verified。追加 configurations 與 prefixes，綁定序號、接收水位、配置摘要及原生批次設定。原表仍供舊讀取器使用。 |
| 02 normalization_report.json | 頂層 contract_version、起迄時間、接收餘量、mapper_reference 與 run_merge。inputs 逐項記錄歸檔身分、選版、收據、序號、原生來源生效區間、歷史視圖及切點。 |
| 02 csv_receipts | 每份檔案含相對路徑、schema_version、整檔列數、事件首末微秒、位元組與 SHA-256，含表頭空檔。維持原始 rows、timestamp_ranges 欄位。 |
| 03 comparison.json | 上游版本、參考檔身分、比較規則、來源依賴、事件區間、兩側結果及修訂關係。缺乏摘要的舊檔案僅能驗證已知欄位，標記 legacy_unverified。 |

按每次已驗證發布保留批次設定的快照，載入時按原生來源展開生效起訖。Binance 深度要求快照和增量共同有效，OKX 舊聚合與逐筆來源保留原始頻道及歷史衝突證據，ticker 多路提供各自欄位。配置生效和原生實收統計分開。歷史整理以控制事件、session 和 generation 配對，絕不推算請求開始時間，整理完成後用 02 實際重播驗證再發布。

02 原指令維持 `--as-of first-ready`，按事件右界加 120 秒選第一份合格收據。補入遲到資料改用 `--as-of latest`。未指定右界取最新已驗證前綴。單一連續歸檔可用互斥的 `--as-of-seq N` 指定已驗證正式序號。序號必須符合接收餘量和已發布歷史切點。需要重跑舊歷史版本時，須保留原版 history 視圖和相應程式版本。未保存批次設定歷史的舊歸檔無法事後證明當時完整訂閱範圍。

[第三批 311 項通過](results/batch3.json)。八組原始觀察均已有對應測試，並驗證不同版本、可攜備份和相同列數內容替換。

## 第四批

```text
01 連線與租約 → spool → MergeStore 單一交易 → outbox / recovery → archive
                            ↑ 副本證據                         ↓
     狀態顯示、修復與交接讀取共用 observations        common 契約與水位
                                                              ↓
02 input_plan → replay_input → mapping → 各市場 mapper + books → csv_output
       ↑                          coordinator                    ↓
   raw_history 歷史視圖與切點                          正規化報告與逐檔收據
                                                              ↓
03 discovery → event_window + csv_input → engine → quality / revisions
                                            ↓
                                   雙向差異與抽樣
```

01 `settings.json` 的 `redundancy.quiet_quote_symbol` 可指定一個 Binance 現貨商品，省略沿用 GRTUSDT，null 停用。探測只核對訂閱與同商品一檔，永不寫入行情。顯示、修復與退役各自取用同一套來源觀測及原因碼。02 保留 normalization.py 舊匯入，協調器集中處理凍結與失敗回退。03 差異匯出直接使用引擎，依成交 ID 或事件多重集合比較。

從 Step2 目錄執行，BATCH 必須為新名稱，DAY 是已有足額歸檔的 UTC 日，REF 是標準市場與資料類型目錄的父目錄。

```bash
python3 -B 02_normalize_tardis/02_normalize_tardis.py --exchange binance \
  --input 01_collector/output/raw/merged/binance --date "$DAY" --batch "$BATCH"
python3 -B 03_compare/03_compare_tardis.py --exchange binance --date "$DAY" \
  --normalized-root "02_normalize_tardis/output/$BATCH" --tardis "$REF" \
  --output "03_compare/output/$BATCH/$DAY/binance" --strict
```

新目錄 `<批次>/daily/<日期>/<交易所>`、舊目錄 `merged/<交易所>/<日期>` 和既有 sample 皆可搜尋。多份報告須明確指定 `--ours`。交易所和事件窗由 02 報告驗證。市場摘要的成交分母為雙側各自的相異 ID 數，content_agreement 為共用 ID 中有相符內容的比例；其他類型依重複次數匹配。分母為零時比率為 null。
