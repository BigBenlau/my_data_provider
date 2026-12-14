# 03 Tardis 對帳工作指引

逐市場找出 Tardis 獨有事件、本地獨有事件，以及能對到同一成交 ID 卻有欄位不同的事件。對缺少唯一 ID 的行情，另外追查時間戳、內容與出現次數。每個結論都應能從 `comparison.json` 追到市場、商品、UTC 窗口及具體樣本，再決定應改 01、02 或 03。[step2 規則](../AGENTS.md) · [比對程式](03_compare_tardis.py)

## 執行前固定檢查

1. **輸入層級。** 以 server 的 `tardis_sample/step2/` 為工作目錄。`--ours` 指向 02 **單家交易所的輸出根**，其下才是市場目錄。例如檔案在 `.../binance/binance/book_ticker/日期_BTCUSDT.csv` 時，根是第一層 `.../binance`。`--tardis` 指向參考資料共同根，使用專案的 `tardis_sample/download_csv.py` 下載時為 `../datasets`。若缺參考檔，查下載腳本的 `FROM_DATE`、排他的 `TO_DATE`、商品、類型與下載執行結果。[下載腳本](../../download_csv.py)
2. **相同基準。** 用 `(市場, channel, UTC 日期, symbol)` 對檔，按事件時間取 `[start, end)`。兩側可分別使用 `.csv`、`.csv.gz`，並核對表頭與欄位順序。同一側同一鍵有兩份檔案會報錯。保存兩側輸入路徑、程式版本及 UTC 窗口，每次比對指定新的結果目錄。
3. **列全範圍。** 按當次採集設定及參考下載清單列出應有的市場／商品／channel，再核對報告。新版從 02 報告的當次設定建立每個市場、商品及目標表的生效時窗，兩側均缺也列為 `missing_both`。檢查 `assessment`、`local_evidence`、`native_channels` 與兩側的 `exists`、`rows`。舊資料無設定時會標示 `observed_instruments_only`，只能列出觀測過的商品。`75d910ba` 的 03 只遍歷本地檔案，解讀舊報告須補做這項檢查。
4. **五家的全部 channel。** 以五個單家輸入各跑一次，03 會自動遍歷該家現貨及期貨的支援類型。每家使用獨立輸出目錄。CLI 預設 4 個 worker，可用 `--jobs` 調整同時處理的市場、商品、channel、UTC 事件日組合數。每項結果從該家的 `comparison.json` 讀取，先確認實際 `results` 範圍與窗口。
5. **book_ticker 記憶體。** `--book-ticker-max-keys` 預設為 1000000，按每個 worker 的本地與參考兩側相異事件鍵數相加。到達額度會把累計的次數分批寫入該組專用的暫存 SQLite。同時增加額度與 worker 數會增加總記憶體需求。日誌 `event=book_ticker_timing` 的 `load_seconds` 包含讀檔、計數與讀取期間的分批寫入，`summary_seconds` 包含最後彙總，`spilled=True` 表示該組使用了磁碟暫存。

在 server 的 `step2/` 直接執行下例，預設使用批次 `run002+1126`、Binance、2026-11-28 UTC 整日及 `../datasets`。這些值集中在比對程式檔頭。[每日設定](03_compare_tardis.py)

```bash
python3 03_compare/03_compare_tardis.py
```

換日期或交易所時用 `--date`、`--exchange` 覆寫。程式從批次的 `daily/<日期>/<交易所>` 與 `sample-<日期>-*/<交易所>` 查找具有 02 報告的目錄。也支援 `--normalized-root` 指定批次或舊 `merged/<交易所>/<日期>` 根目錄，驗證報告內的交易所和時窗。有多份時必須用 `--ours` 指定。每次執行的報告位於 `03_compare/output/<批次>/<起始事件日>/<交易所>/<UTC 啟動時間>/comparison.json`。指定 `--output` 可使用自己的新目錄。

比較五家同一天的全部 channel 時可逐家執行。

```bash
(
  set -e
  for ex in binance bybit okx coinbase upbit; do
    python3 03_compare/03_compare_tardis.py --exchange "$ex" --date 2026-11-28
  done
)
```

自動選取輸入時，03 要求狀態為 `complete` 或 `completed_with_warnings` 的 02 報告。指定 `--ours` 時也可加 `--require-normalization-report` 要求正式報告，單獨比較歷史 CSV 時可省略這個選項。核對 `comparison.json.upstream` 中的警告數、原因、缺失序號筆數、重播區間及各 run 的提交上限。逐列的 `exchange` 或 `symbol` 和檔案身分不符時，該組會產生 `invalid_input`、來源側、路徑、行號與期望／實際值。市場彙總的 `invalid_pairs` 列出被排除的組數。相鄰檔的事件日仍可與檔名日期不同。[報告與身分核對](03_compare_tardis.py)

## 正式驗收與舊版資料

`--strict` 會先保存可用的診斷，再以結束碼 2 回報未達正式條件。檢查 `quality`、`upstream` 和 `revisions`。例如上游歷史缺乏設定版本、缺交付收據、重複成交 ID、無效檔案、雙側有差額、未齊接收日或修訂未完成，都需要覆核。格式可辨識的壞檔只影響該組。磁碟、權限、資料庫失敗或來源換版會中止整批發布。

`reference_index.hits` 與 `reference_index.scanned` 各自記錄快取命中和實際掃描的檔案數。主程式與單商品差異工具可明確指定同一個 `--reference-index`，共用相同檔案版本的事件日索引。見 [本機驗收與重跑](../review/ACCEPTANCE.md)。

## 每次報告的統計口徑

先按交易所分開現貨與期貨／永續，再按 **每一個 channel** 列匹配數、雙方分母、雙向覆蓋率、雙方未匹配數及可複製的抽樣命令。Bybit 的 `bybit` 是永續、`bybit-spot` 是現貨。OKX 的市場名為 `okex`、`okex-swap`。Upbit 現貨只有 `trades`、`quotes`。缺檔、空窗及不適用項目分開列明原因。

| 指標 | 計算及判讀 |
|---|---|
| 成交 ID 覆蓋 | 共有的不同 ID 數為 `shared_trade_ids`。分別加上 `only_tardis_ids`、`only_ours_ids` 得到兩側分母。直接讀到的 `tardis_id_coverage`／`ours_id_coverage` 只衡量 ID 交集。 |
| 成交嚴格一致性 | 用 `ids_with_matching_content` 作分子，同 ID 至少有一組 `timestamp, side, price, amount` 均相同才計入。另列共有 ID 但無相同內容的數目，以及各側 `ids_with_conflicting_content`，避免同一 ID 的多種內容被掩蓋。 |
| 其他 channel 的逐列一致性 | 按 `timestamp` 加業務欄位精確匹配，忽略 `local_timestamp`，數值先做十進位正規化。同內容兩側各有 m、n 列時，取 `min(m, n)` 並加總為 `exact_event_rows_matched`，分母為各側窗內列數。分別列出 `unmatched_tardis_rows`、`unmatched_ours_rows` 和重複列。 |
| 跨商品彙總 | 同市場、同 channel 先加總各商品分子與各側分母，再各自相除。列明納入哪些商品及缺檔項。分母為零顯示 N/A。每個百分比都要能還原成「匹配數／該側分母」。 |
| 一檔價量與接收時間 | `quotes`、`book_ticker` 可另報最佳買賣價量（BBO）不同狀態的雙向覆蓋。這項指標忽略時間、順序及次數。Binance 現貨原生一檔缺 E 時，各自的接收時鐘會影響嚴格匹配。成交的接收時間差也包含主機時鐘及路徑差異。 |

## 跨 UTC 日對帳

03 與單商品差異匯出都按列內的 `timestamp` 取左閉右開事件窗。參考檔按名義接收日尋找，額外核對前後 120 秒涉及的日期；缺檔以 `missing_reference_receive_dates` 標示。每個相關商品的既有參考檔初次會串流建立日期索引，之後按檔案版本重用，同一檔中晚數日才收到的事件也會回到原事件日。主對帳自動建立輸出時，各次執行共用 `REPORT_ROOT/.tardis-event-days.sqlite`。明確指定 `--output` 時，索引預設位於該目錄的父目錄。兩個工具都能用 `--reference-index` 指定共用位置。

02 已發布的舊日修訂會在 03 的新輸出中另行比對。只有參考端收到延遲列、而舊日的本地結果不在本次輸入時，可用 `--local-history` 指定舊日 02 輸出根或其按日排列的父目錄。報告的 `needs_local_history` 表示該日等待可覆蓋的本地版本。若新 run 只含舊日遲到資料，`needs_combined_replay` 會列出新舊來源，須將兩個原始 run 交給 02 重播後再比對。日內版本用 `compared_to_cutoff` 列出本版的截止時刻。`coverage_by_market_type` 列出實際匹配數、參考分母及覆蓋未定項數；來源使用接收時鐘時，對照報告中的回退計數及 BBO 狀態覆蓋。

## 從樣本定位到要改的程式

在 server 的 `step2/` 設定 `OURS` 為待查交易所的 02 輸出根、`DAY` 為 UTC 日期。下例抽 Binance 現貨 BTC。其他市場照報告替換 `--market`、`--channel`、`--symbol` 及對應的 `OURS`。選短窗可加 `--start`、`--end`（都在該 UTC 日的邊界內）。`--sample 3` 會按鍵排序，對每側每種原因最多顯示三例，該窗口的未配對總數含所有差異。需要全部列時，改用 `--output` 指定新的 `.csv.gz`。[抽樣工具](export_pair_differences.py)

```bash
python3 03_compare/export_pair_differences.py \
  --ours "${OURS:?請先設定單家 02 輸出根}" --tardis ../datasets \
  --market binance --channel trades --symbol BTCUSDT \
  --date "${DAY:?請先設定 UTC 日期}" --sample 3
```

| 樣本證據 | 要查的下一步 |
|---|---|
| `only_id` | 取一筆單側 ID 和同分鐘一筆共有 ID 作對照，回查 02 報告實際讀取的 01 run、冷熱封段及相鄰 UTC 日。raw 有該 ID 時追 02 的過濾、去重、時間單位與檔案路徑。對照 ID 可找到而差異 ID 仍缺時，追 01 的訂閱、斷線及積壓。 |
| `id_content_mismatch` | 看 `changed_fields`，逐一對回原生時間、方向、價格與數量。OKX 聚合成交與逐筆成交需核對粒度、合約張數及採集版本。 |
| `extra_copies` | 查原生序號、來源 session、批次成員與 run 交集，驗證額外副本形成在哪一層。Coinbase 的滾動統計變體可用序號追查。無可靠 ID 的清算需保留真實同值事件的可能性。 |
| `unmatched_event` | 唯一同時間候選可用 `changed_fields` 看值，多候選或無候選時分別查時間軸、來源發布頻率、訂單簿暖機與快照。衍生品 ticker 逐欄比較 `index_price`、`mark_price`、`open_interest`、funding 等首次有值與變動時間。候選只作診斷。 |

## 修正後如何驗收

- 先用能重現差異的最小樣本驗證原因，再比較受影響的完整窗口及一個原先匹配的對照商品或 channel。02 的修改用相同 raw、封段上限與參考 CSV 重播。01 新增來源用新舊方案可比、且 Tardis 已有資料的時段。03 的修改直接對同一對 CSV 再跑。記錄之前／之後的匹配數與雙側差額。
- 舊 run 只有表頭的 OKX 永續清算、兩邊均無資料的窗口及來源未訂閱，應保留各自的狀態。引用歷史結果時附日期、版本與資料範圍。[2026-11-28 五家逐 channel 基線及 server 驗收指令](output/run002+1126/analysis-2026-11-28.md)
- 修改對檔、計數或抽樣時，從 `step2/` 跑下列固定案例，覆蓋同 ID 內容差異、額外副本、缺檔範圍、時間窗邊界及同時間多候選。記錄是否另做過 server 整日複驗。[03 完整執行命令](../RUN_01_02.md)

```bash
python3 -m unittest discover -s tests -p 'test_pipeline.py' -k ComparisonTests
python3 -m unittest discover -s tests -p 'test_comparison_samples.py'
```
