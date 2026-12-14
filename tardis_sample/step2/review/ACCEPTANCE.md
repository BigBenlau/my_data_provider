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
[第四批 316 項通過](results/batch4.json)。同一個輸入在第三、四批的 32 份 CSV 全部相同。驗收記錄也包含相同的雙側匹配計數。03 的比較引擎與抽樣程式直接共用欄位規則，合併儲存的交易責任仍在 MergeStore。

## 第五批

### 兩輪完整驗收

```bash
python3 -B tests/verify_step2.py --batch 5 --output evidence/final-one
python3 -B tests/verify_step2.py --batch 5 --output evidence/final-two \
  --previous evidence/final-one/summary.json
```

新目錄內的 `summary.json` 是該輪結果，`runs` 保留各子程序記錄。以 [原有測試清單](original_tests.json) 比對所有 293 個名稱並檢查跳過數，逐一核對 [八組回歸](../tests/test_refactor_contract.py)、五家原文與獨立預期、設定及樣本雜湊。另有 1、2、4 個 Binance worker，03 按 1、2、4 個程序分別使用 1,000、50,000、1,000,000 個一檔鍵額度。兩次結果會核對程式版本、觀察值、樣本、完整逐組業務內容摘要、差異抽樣與原檔保護。耗時和 RSS 保留個別紀錄。

三分鐘測試使用先前保留的本地 CSV 作參考。合格代表修改前後業務內容一致。舊資料的來源及配置完整性仍需覆核。正式 `--strict` 另檢查上游處理、配置憑證、CSV 契約、重複或衝突的成交 ID、缺檔、未完成修訂、參考窗口和雙向差額。即使業務資料相同，欠缺交付證據仍保留診斷並回傳 2。資料換版或儲存故障時整批停止。

### 大型重播與對帳

- 同一凍結計畫的歷史修訂共用第二次完整暖機，每個事件日獨立輸出收據與統計。一般模式的原文消費量上限為兩遍，跨商品重置觸發順序回退時另計。120 秒只用於接收餘量。
- Bybit 每個 session 的深度暫存只保存一次來源身分及必要原文、序號、時間與位置。正常序列直接按提交序讀取，倒序以事件時間、原生序號、提交序重排。Binance 分岔歷史用可逆十進位字串保留異動前價量，文字訊息共用 worker 內的 Decimal 解碼器。
- 警告超過 1,000 筆時，報告只內嵌前 100 筆。對應的 `recovery_warnings.jsonl` 含全部明細，`warning_detail` 記錄 SHA-256、筆數、原因及缺序總數。移動 02 報告需一起保存明細，歷史整理也會逐筆檢查。
- 03 在主程序準備版本化事件日索引，成批提交變動的檔案。以路徑、裝置、inode、大小、mtime 與 ctime 驗證版本。不同工作和差異匯出指定同一個 `--reference-index <可寫路徑>` 即可重用。更新後會另建 v6 表。只對可丟棄的計數暫存庫關閉寫入日誌，歸檔、交付和共用索引沿用交易保護。

### 重測效能

在同一台機器用相同 Python 版本執行。下列命令在本機新建驗收資料夾，以 Git 匯出兩個基準程式版本，保留現有工作目錄。每種情境三次取中位數。採集的配對測量讓新舊各一個獨立程序共用同一段機器負載，只用已保存的公開行情離線模擬。

```bash
mkdir -p evidence
D="$(mktemp -d "$PWD/evidence/recheck-XXXXXXXX")"
mkdir -p "$D/base" "$D/four" "$D/paired"
git archive 8e7bdfb . | tar -x -C "$D/base"
git archive 5806bca . | tar -x -C "$D/four"
python3 -B tests/bench_pipeline.py --code "$D/four" --output "$D/before"
python3 -B tests/bench_pipeline.py --output "$D/after"
S=01_collector/output/raw/binance-3min-1YzRNr/binance/archive/2026-12-04.jsonl.gz
for speed in 1 6; do
  for n in 1 2 3; do
    STEP2_BENCH_CODE="$D/base" TMPDIR="$D/paired" python3 -B tests/bench_capture.py \
      "$S" planned "$speed" > "$D/paired/base-$speed-$n.json" &
    old=$!
    TMPDIR="$D/paired" python3 -B tests/bench_capture.py \
      "$S" planned "$speed" > "$D/paired/head-$speed-$n.json" &
    current=$!
    wait "$old" && wait "$current" || exit 1
  done
done
python3 -B tests/bench_summary.py --before "$D/before" --after "$D/after" \
  --paired "$D/paired" --output "$D/performance.json"
```

`review` 列出成本增加或吞吐量下降至少 10% 的指標，逐一檢視原始值和同環境重測。檢查程序會拒絕資料不一致。達複查門檻時仍需審查，不會自動核准退步。01 的延遲每組每 32 幀取樣一次，磁碟每 2,048 幀與排空後取樣。02／03 的 P99 為每完整千筆串流消費時間，收尾和暖機總成本包含在總耗時。磁碟每 50 毫秒取樣工作目錄，含輸出，不計 SQLite 已解除目錄連結的暫存檔。這些數值不代表交易所端到端延遲或作業系統精確的磁碟最高占用。

詳見 [本機驗收結論與伺服器清單](GLOBAL.md)。
