# Step2 架構與程式碼審核

審核日期 2026-12-14　｜　基準 `8e7bdfb99655c0677b152282bd89292db39e46ab`　｜　[離線重現程式](reproduce.py)

> 本文保留基準版本的問題和行號。修正、驗收與仍需複驗的範圍見 [五批重構結果](GLOBAL.md) 及 [操作與契約](ACCEPTANCE.md)。

**建議保留 01 採集、02 重播、03 對帳三個獨立入口。最先修的是 Binance 期貨深度分岔。** 01 有足夠證據認定兩席序號重新匯合，02 卻在同一份歸檔停止產生報價。其次要固定每次交付的來源、時窗和版本，讓同一份歷史資料在新增商品或跨日修訂後仍可核對。

五家交易所的預設商品、表名和檔名規格能接上。長期運行時，**「歸檔已驗證」「行情可重建」「可與指定版本對帳」須各自有證據**。下表是本機固定資料能重現的結果，並不表示正式環境已經發生相同比例的損失。

| 優先級 | 位置 | 在基準版本觀察到的結果 | 建議第一步 |
|---|---|---|---|
| P0 | 01 → 02 | Binance 期貨分岔後匯合，單路對照有 5 列 quotes，分岔組只剩 2 列 | 02 區分替代分支與真正缺序，01 保留補快照能力 |
| P1 | 01 換批 | BTC 舊席能領取新增的 ETH 持倉量任務，寫入緩衝後拋出 `KeyError` | 領取租約前按本批任務清單篩選 |
| P1 | 01 → 02 → 03 | 已驗證序號和成交不變，後續新增 ETH 令舊時窗覆蓋率從 1/1 變成 1/2 | 保存各來源生效區間 |
| P1 | 02 多批次 | 兩個仍運行的重疊 Bybit 歸檔通過一般模式，2 列 quotes 變成 4 列 | 統一採集右界，在建立輸出前拒絕重疊 |
| P1 | 歷史整理 → 02 | 帶舊式快照控制事件的資料直接重播有 3 列 quotes，整理後為 0 列 | 保留快照協議，發布前驗證可重播性 |
| P1 | 03 修訂 | Binance 昨日成交修訂選中 Bybit quotes，主報告顯示 `compared` | 按交易所、目標商品與類型和日期逐項檢查 |
| P1 | 02 → 03 | 02 報告有 2 列，實體 CSV 截斷後僅餘 1 列，03 仍回報 `assessed` 和 `invalid_pairs=0` | 加入逐檔收據與完整性檢查 |
| P2 | 02 重跑 | 最新已驗證序號從 1 推進至 2，重跑相同時窗仍讀 1 | 明訂首版、最新版與指定版的選取方式 |

P0 建議在把受影響的 quotes 當作連續行情前修正。P1 應在相應的換批、歷史整理或正式驗收前處理。P2 可保留現有預設並補足操作語義。優先級按影響與觸發條件判斷，不代表已量得發生頻率。

## 現有架構與對接

| 階段 | 已有保障 | 邊界上還缺甚麼 |
|---|---|---|
| 01 | A/B 各自持久化、封段。合併器按原生身分處理副本，將決策、游標和待寫內容一併提交。混合日檔按 UTC 接收日存放，驗證後才推進正式水位。 | 需要保存哪個批次承諾採哪些來源、何時生效。序號可達與訂單簿可用要分開。 |
| `raw_history` | 可盤點、抽查、整理舊批次，發布歷史前綴與 live 切點。 | 轉檔也要驗證 02 所需的控制事件與快照欄位。 |
| 02 | 從已保存的原文暖機。由 mapper 處理 L2、ticker 合併、成交去重，按 UTC 事件日寫 CSV。支援缺段回復、交接與修訂。 | 凍結實際資料版本、來源設定和採集右界，逐商品記錄簿失效與恢復。 |
| 03 | 按事件時窗、商品與類型比對。成交有 ID 與內容指標，其他事件保留重複次數，參考日索引可找遲到資料。 | 需要先證明選對批次、讀到完整輸出，再判定每個目標的對帳狀態。 |

**應保留的實作**包括 [01 合併交易](../01_collector/storage/delivery.py#L374)、[歸檔讀回驗證](../01_collector/storage/archive/channels.py#L149)、[worker 回收](../01_collector/storage/segments/merge.py#L190)、[驗證水位](../01_collector/storage/segments/cohorts.py#L98)、[02 缺段範圍處理](../02_normalize_tardis/replay_input.py#L216)、[03 分批寫入 SQLite](../03_compare/book_ticker.py#L15) 與 [暫存後發布](../03_compare/03_compare_tardis.py#L357)。重構時維持原始資料唯讀、各階段輸出分離，保留 01 根據原生身分整合固定 A/B 副本的權限。L2 與行情語義仍歸 02。

### 五家交易所的預設範圍

以 [01 設定](../01_collector/settings.json)、`01_collect.py plan`、[共用來源對應](../common/source_coverage.py#L4) 和五個 mapper 的支援表展開，比對 [下載設定](../../download_csv.py#L19)。兩端 `(market, symbol, type)` 集合的對稱差為空。以下為 BTC、ETH、SOL、GRT 四項商品的計畫數，實際檔案與列數仍取決於該次 run。

| 交易所與市場 ID | 每席原生來源 | 每席 WS 組 | 每事件日目標組合 | 需要獨立保留的規則 |
|---|---:|---:|---:|---|
| Binance · `binance`、`binance-futures` | 48 | 12 | 32 | [現貨 U/u、期貨 pu、候選快照](../02_normalize_tardis/mappers/binance.py#L30)，現貨 bookTicker 缺 E 時標註使用接收時間 |
| Bybit · `bybit-spot`、`bybit` | 32 | 8 | 32 | [一檔與 50 檔](../02_normalize_tardis/mappers/bybit.py#L44)各自處理，重排受 session 邊界限制 |
| OKX · `okex`、`okex-swap` | 48 | 12 | 32 | [舊聚合與新逐筆](../02_normalize_tardis/mappers/okx.py#L14)分開識別，列出缺少的衍生品欄位來源 |
| Coinbase · `coinbase` | 12 | 3 | 12 | [逐來源 session 的簿](../02_normalize_tardis/mappers/coinbase.py#L44)和 ticker 變體去重 |
| Upbit · `upbit` | 8 | 2 | 8 | [成交與完整簿快照](../02_normalize_tardis/mappers/upbit.py#L18)，只對 trades、quotes |
| 合計 8 個市場 | **148** | **37** | **116** | WS 組數未計雙席、換線或交接時額外連線 |

日常執行有兩個限制。第一，[02 每日範例](../02_normalize_tardis/README.md#L84)寫到 `output/merged/<family>/<day>`，[03 自動尋檔](../03_compare/03_compare_tardis.py#L406)卻在 `output/run002+1126/daily/<day>/<family>` 和 `sample-<day>-*/<family>` 搜尋，還有[指定樣本優先](../03_compare/03_compare_tardis.py#L29)。若單獨給 `--ours` 指向日期目錄，[預設輸出標籤](../03_compare/03_compare_tardis.py#L457)還可能採用日期當交易所。第二，本機 `../datasets` 只有 2026-09-18 的 116 個 CSV 壓縮檔，03 預設日為 2026-11-28，本次可重播樣本為 2026-12-04，三者日期不同。

短期可在 03 明確傳入 `--ours`、`--exchange`、`--date`、`--tardis`、`--require-normalization-report` 和新的 `--output`。後續讓 03 以 02 報告的 `family` 和事件窗核對參數，提供 `--normalized-root` 搜尋既有兩種結構。多個版本同時符合時列出候選並要求明選。新產物可統一採用 `output/<batch>/daily/<day>/<family>`，每次使用新批次，既有資料不用搬動。

## 八個可重現案例與具體修改

### 1．P0　分岔匯合後，Binance 期貨 quotes 中斷

[重現 forks](reproduce.py#L86) 用同一張 `lastUpdateId=100` 快照。兩席先到 100，之後分成兩條有效的原生鏈。每次更新都把最佳買價數量設為當前 `u`，兩路在 130 的簿內容相同。

```text
A     100 → 110 ─┐
                 ├→ 130 → 150 → 170
B     100 → 115 ─┘
```

**實測**　對照組 B 複製 A，01 留 6 筆 raw，02 輸出數量序列 `100,110,130,150,170`。分岔組 01 留 8 筆 raw，有 `fork_proofs=(100,130)`，未解合併缺口為空，補快照請求為 0。02 在 1、2 個 Binance worker 下都只輸出 `100,110`，`mapper_issues.sequence_gap=1`，`status=complete`。03 對無分岔組匹配 2/5。此處 5 是受控對照的列數，不能當作 Tardis 應有列數。

**根因**　[01 的分岔判定](../01_collector/runtime/replicas/replica_monitor.py#L54)找到共同前序與後繼，將缺口標為已解決。[補快照](../01_collector/runtime/replicas/replica_monitor.py#L110)只取未覆蓋缺口，且[定期快照預設關閉](../01_collector/collectors/binance.py#L23)。02 目前已處理 110，[暫存規則](../02_normalize_tardis/books/binance.py#L34)只接住超前的 `pu`。另一支 `pu=100,u=115` 直接進入 [Book.update](../02_normalize_tardis/mappers/binance.py#L43)，使 [BookEngine](../02_normalize_tardis/mappers/binance.py#L83)清空有效簿。即使完整鏈的下一筆已到，也得等另一張可銜接快照。

**修改建議**

1. 先加 01 → 已驗證歸檔 → 02 → 03 的完整測試。[現有 01 測試](../tests/test_binance_depth_health.py#L34)驗證分岔證據，[02 測試](../tests/test_pipeline_boundaries.py#L183)驗證線性倒序，兩者之間缺少這個交接案例。
2. 在 02 依市場、商品、邏輯 session 與快照世代保存有上限的候選邊。已同步後將 `pu == last`、`pu > last`、`pu < last < u` 分成直接銜接、等待前序及候選分支。保留已驗證主鏈，對分支區間延後發布，必要時從共同前序重播並比對兩路受影響價位。確認匯合才依固定規則採一條連續路徑，禁止把兩支增量逐筆混用。候選快照的[緩存重播](../02_normalize_tardis/mappers/binance.py#L272)也要套用相同規則。
3. 找不到共同前序、兩路價量不一致、過了記錄或時間上限時，停止受影響商品的 quotes，記錄首末 seq、`pu/u`、停報與恢復時間。01 可將「已見分岔」另列為有冷卻及配額限制的保護性快照觸發條件，原生缺口狀態仍獨立保存。02 必須能僅依歸檔原文重播，不依賴可回收的 `merge.sqlite`。
4. 驗收須覆蓋 A/B 順序互換、分岔發生在快照回應前、缺少匯合點、兩路最優價相同但次檔不同、真正缺序與新快照恢復。本例的 130、150、170 均應可見，兩種 worker 數輸出一致。共同序號本身不能證明兩份 L2 相同。

### 2．P1　換批共用 REST 排程，舊席可領到未配置商品

[重現 lease](reproduce.py#L115) 使用同一 SQLite 排程、兩份設定和模擬 HTTP 回應。舊席僅有 BTC，新增 ETH 後只讓 ETH 持倉量任務到期。舊席領到 `binance-futures/ETHUSDT/openInterest`，向模擬 spool 送出 1 筆，再拋出同鍵的 `KeyError`。測試未啟動 Docker 或訪問外部服務。

[換批允許擴充來源](../01_collector/deploy/rotate.py#L39)，[新舊席共用配額](../01_collector/deploy/launch.py#L103)。[初始化](../01_collector/runtime/network/rest_schedule.py#L58)把任務加到共用表，[ready_jobs](../01_collector/runtime/network/rest_schedule.py#L208)按到期時間和優先級選取。[rest_ready](../01_collector/runtime/worker.py#L218)對沒有深度依賴的 OI 直接放行。[回應寫入後才查本席統計](../01_collector/runtime/worker.py#L255)，此例外會傳到 [worker 生命週期](../01_collector/runtime/worker.py#L300)，可能中止整席。

**修改與驗收**　保留共用的 IP 權重、冷卻、並行數與租約。由每個 worker 的固定配置展開允許任務，單獨加入該市場的 metadata 任務。在一般佇列、暖機與 OI 接手查詢裡，先篩選允許的 ID，再做排序、`LIMIT` 及預算扣除。請求送出前再做一次檢查。先讓所有參與交接的版本支援篩選，再擴充訂閱，避免舊映像仍能領走新任務。測試舊席不能領 ETH、新席正常領取、共用 BTC 只有一份有效租約、超過 100 個無權任務不會阻塞合法任務。

### 3．P1　新增商品改變過去的對帳分母

[重現 settings_change](reproduce.py#L148) 在第 0 至 50 秒只採 BTC，參考側的 BTC、ETH 各有一筆測試成交。第 200 秒才登記 BTC＋ETH 的新批次，未再寫入行情。兩次凍結的 `seq=1`、本地成交 1 列、參考檔相同。03 從 BTC 的 1/1 變成 1/2，新出現的 ETH 被判為 `missing_local`。

[cohorts.attach](../01_collector/storage/segments/cohorts.py#L31)以最新設定和身分更新連續歸檔的 manifest，沿用最初的啟動時間。[歷史整理](../raw_history/lib/output.py#L23)與 [02 歷史拼接](../02_normalize_tardis/history_input.py#L60)還會分別聯集商品與頻道，可能組出從未同時啟用的組合。[02 報告](../02_normalize_tardis/replay_report.py#L66)只帶整批的 `expected_sources`，[03 Scope](../03_compare/event_window.py#L102)再把同一段時間套到每個商品。

**修改與驗收**　01 在歸檔內追加保存每批的 `run_id`、設定與程式雜湊、原生來源清單、採集起訖與生效證據。登記、實際啟動和收到第一筆是三件事。沒有成交的已啟用商品也應列入，不能用首筆事件決定分母。每個已驗證邊界綁定設定版本，兼顧只有副本或沒有新 raw 時序號不動的情況。歷史整理保留原區間。02 以實際來源逐項輸出有效區間，03 對同一序列取區間聯集再裁切，保留中途停採的空檔。舊資料缺少可信證據時標示範圍不確定。測試新增 ETH 前仍為 1/1，生效後若有參考成交而本地缺失才算漏收。

### 4．P1　一般多批次重播漏掉運行中的區間重疊

[重現 overlap](reproduce.py#L168) 建立兩個獨立、仍運行的 Bybit 歸檔。起點相差 100 微秒，各有同一份快照和增量，兩者都已驗證到第 180 秒。單目錄得到 2 列，交給一般多 run 父目錄得到 4 列且狀態為 `complete`。這個觸發條件涉及多個獨立根目錄，普通單一 `merged/<family>` 的內部 A/B 交接仍走原合併器。

[ReplayJournal.plan](../02_normalize_tardis/replay_report.py#L43)找不到 `capture_end_us_exclusive` 或 `ended_us` 時，以開始時間當終點，讓運行中輸入看起來是空區間。[03 的右界算法](../03_compare/event_window.py#L85)則會使用要求的接收水位，舊 `ended_us` 也多保留一微秒。

**修改與驗收**　統一產生左閉右開的採集區間。已停批次優先採明確的排他右界，只有舊版包含式右界才加一微秒。運行中的已驗證前綴用實際接收水位判斷已知重疊，更晚的未定部分保留開放狀態。普通模式對無法證明先後的多個運行中來源直接拒絕。已停止的較早 run 才可走[明確交接模式](../02_normalize_tardis/normalization.py#L371)。測試還要包括恰好相接、只重疊一微秒、已發布歷史及換批前後的歸檔別名。

### 5．P1　歷史轉檔丟失舊式快照配對資訊

[重現 legacy](reproduce.py#L188) 的舊式 v3 固定資料含 `snapshot_begin`、同世代的快照與三筆增量，沒有 `request_started_us`。原始 5 筆直接進 02 有 3 列 quotes。經 `raw_history build` 後保留 4 筆，重播得到 0 列，並有 `invalid_payload=1` 和缺欄警告。此結論限於依靠控制事件的舊格式。本機 `layout-smoke-20261126` 的兩筆深度快照均有請求時間與世代。

[轉檔忽略控制事件](../raw_history/lib/combine.py#L149)，並將[保留的列標成 merged](../raw_history/lib/combine.py#L121)。[02 一般封裝檢查](../02_normalize_tardis/replay_input.py#L168)對深度要求 session，[merged 快照](../02_normalize_tardis/mappers/binance.py#L250)卻還需要請求開始時間與世代。封段摘要和筆數驗證無法察覺這種差異。

**修改與驗收**　先在歷史輸出發布前驗證快照格式，缺少轉換證據時列出來源和 seq，阻止發布受影響版本。相容層可明示舊式 session、世代與控制事件，沿用 [原有生命週期](../02_normalize_tardis/mappers/binance.py#L201)。禁止用回應時間猜請求開始時間。分別測試單一來源直接重播、build、consolidate 後的 quotes 和重置行為。保留 OKX [舊聚合重疊證據](../raw_history/publish/matching.py#L101)與 [02 的明確排除](../02_normalize_tardis/normalization.py#L271)，跨格式差異須有逐項理由。

### 6．P1　03 的跨日修訂會採用其他交易所的歷史結果

[重現 revision](reproduce.py#L222) 主窗是 1 月 2 日的 Binance 期貨成交。參考檔帶有一筆 1 月 1 日成交，`--local-history` 只提供覆蓋 1 月 1 日的 Bybit 結果。基準版本把修訂寫為 `compared`，子報告唯一的組合卻是 Bybit quotes，狀態為 `missing_reference`。

[References.prepare](../03_compare/event_window.py#L238)把遲到資訊按接收日累積，[revised_reports](../03_compare/03_compare_tardis.py#L338)只保留待修訂日期。[revisions_for_day](../03_compare/03_compare_tardis.py#L301)檢查日期與合併後的來源時窗，沒有驗證家族或目標商品與類型，且子程式能回傳就標成已比對。

**修改與驗收**　保存 `event_day → {(market, type, symbol)}` 及觸發原因。檢查候選報告的 `family`、每一組有效時窗與修訂關係，再驗證子報告真的處理了目標。缺少正確歷史時回傳 `needs_local_history`，需拼接時保留 `needs_combined_replay`。有對到目標但缺參考、輸入無效或只到日中，須帶回具體狀態。加測同交易所但錯誤商品、多組中只有一組有歷史，以及其他商品填滿整日時窗的情境。

### 7．P1　03 無法確認 CSV 是否仍是 02 發布的版本

[重現 csv_check](reproduce.py#L241) 使用 02 真實產生的 2 筆成交與報告，參考側只放第 1 筆。所有模式都開啟 `require_normalization_report`，參考側也有相鄰日期表頭，排除參考缺日的干擾。

| 本地 CSV 狀態 | 03 觀察 | 解讀 |
|---|---|---|
| 原始兩列 | `compared`，ID 覆蓋 1/1，內容相同 1 | 只看參考側會忽略本地多出的一筆 |
| 截成一列 | `compared`，ID 覆蓋 1/1，`invalid_pairs=0` | 和 02 宣告列數相違，仍可得到相同參考覆蓋率 |
| 零位元組 | `empty_window`，`invalid_pairs=0` | 失去表頭的檔案與合法空窗混在一起 |
| 第一列多一個欄位 | `compared`，`invalid_pairs=0` | 列寬未被強制驗證 |
| 保留兩列，修改價格 | ID 覆蓋 1/1，內容相同 0 | ID 指標計算正確，單看摘要不足以驗收價格 |
| 時間欄為 `bad` | `ValueError` 中斷該次比較 | 缺少與身分錯誤同等的隔離診斷 |

[報告讀取](../03_compare/event_window.py#L46)只檢查完成狀態。[CSV 讀取](../03_compare/csv_input.py#L8)遇無表頭直接返回，短列補值、長列可被忽略。已有的檔案簽章能查出比較期間的更動，無法識別讀取前已發生的截斷。[比較 worker](../03_compare/03_compare_tardis.py#L217)只隔離身分錯誤，[參考索引](../03_compare/event_window.py#L222)也直接轉換時間值。

**修改與驗收**

- 第一步在 03 串流時同步計算本地**整檔**筆數與事件時間上下界，和 02 的 `rows`、`timestamp_ranges` 比對。分開維護查詢窗內計數，避免將半日查詢誤判為截斷。舊報告未列出的表頭檔要保留相容性。
- 02 在交接去重、worker 合併及檔案關閉後，為每個檔案記錄相對路徑、schema 版本、列數、時間範圍、位元組數、SHA-256，包含零列檔。03 正式模式驗證收據，並在報告留下採用的版本。列數與時間相同的價格改寫要靠摘要才能識別。
- 共用結構化輸入錯誤類型，明列來源側、檔案、列號、欄位與原因。檢查表頭、欄數、必填欄、可空欄、時間、有限數值及 gzip 完整性。將可歸屬的壞檔隔離到受影響組合。磁碟、權限、SQLite 或執行中換版仍應中止發布。提供嚴格模式，先保存診斷，再按驗收條件回傳非零結束碼。
- [成交明細](../03_compare/03_compare_tardis.py#L114)與[市場彙總](../03_compare/03_compare_tardis.py#L268)並列兩側分母、ID 交集、至少一個內容相同的 ID、所有版本相同的 ID、雙向未匹配數。其他類型按 `sum(min(本地次數, 參考次數))` 計。分母為零顯示 N/A。缺參考日的 `provisional_pairs`、缺檔和無效輸入分列。只有一方有額外版本的 ID，須和完全無共同版本分開抽樣。

### 8．P2　重跑同一事件窗仍取首個合格水位

[重現 late](reproduce.py#L205) 事件窗為第 0 至 50 秒，加 120 秒接收餘量。第一份水位達第 180 秒、seq 1。第二筆成交事件在第 2 毫秒，接收在第 190 秒，後續水位達第 360 秒、seq 2。同樣的時窗換新目錄重跑，仍選 seq 1，只有一列。接續處理下一時窗時確實會生成該日的 `revisions`。

[continuous_snapshot](../common/raw_reader.py#L91) 在指定右界時使用 `ORDER BY through_us,seq LIMIT 1`，選擇最早合格的驗證點。這有助於重現原版，但與 [README 的重跑說明](../02_normalize_tardis/README.md#L99)有落差。此例使用未掛載歷史視圖的連續歸檔，沒有證據顯示原文遺失。

**修改與驗收**　先修文件，說明目前要查後續[遲到修訂](../02_normalize_tardis/replay_report.py#L120)。建議增加 `--as-of first-ready|latest` 和指定已驗證版本的選項，預設保留首版。最新版在啟動時一次凍結，仍須滿足接收餘量，禁止直接讀 worker 或未驗證尾段。報告記錄選取模式、要求右界、實際驗證時間、seq、歷史視圖與切點。上述輸入首版應穩定為 1 列，最新版與後續校正版應為 2 列。對[歷史前綴已越過指定切點](../02_normalize_tardis/history_input.py#L53)的情境，要標清實際套用的前綴或拒絕不可重現的指定版本。

## 目標架構與遷移順序

### 先固定交付資料，再分拆程式

```text
01 A/B → 已驗證歸檔、來源生效區間 ─┐
                                  ├→ 02 凍結輸入 → 重建行情 → CSV、報告與收據 ─┐
舊歸檔 → raw_history 歷史視圖與切點 ─┘                                           ├→ 03 對帳、修訂與差異樣本
Tardis 參考 CSV ───────────────────────────────→ 參考檔版本與事件日索引 ───────────┘
```

現有 JSONL、SQLite、CSV 和獨立 CLI 足以實作下列改動。建議先加小型資料結構與邊界驗證，用現有格式逐步擴充。以下欄位和模組為提案。

| 由誰提供 | 新增或固定的交付項 | 消費端驗證 |
|---|---|---|
| 01 與歷史整理 | 每份歸檔綁定 `archive_run_id`。每批記錄 `cohort_run_id`、設定雜湊、程式雜湊及 `(market,symbol,native_channel,from_us,to_us_exclusive)`。在驗證水位綁定版本。 | 02 固定讀取同一批生效區間、歸檔身分和實際序號。缺證據標示未知，禁止以今日設定倒推。 |
| 02 輸入計畫 | 保存 `schema_version`、`family`、事件窗、要求接收右界、實際驗證時間與 seq、歷史版本與切點、重播模式。 | 多程序、順序回退與舊日修訂沿用相同的凍結計畫。舊的已停止批次明列可用的證據。 |
| 02 輸出 | 逐檔收據、各序列有效時窗、映射版本、來源限制、警告摘要、簿失效區間與修訂關係。 | 03 核對家族、時間、逐檔完整性與適用來源。舊報告可查詢，無法證明的檢查列為未驗證。 |
| 03 結果 | 記錄 02 報告摘要、實際使用的參考檔版本、03 程式與比較規則版本、各側分子分母、未評估原因。 | 主報告、修訂和差異匯出能循同一組版本重現。 |

**來源依賴也應有明確規則。** [目前的對應表](../common/source_coverage.py#L17)只要任一來源命中就列出目標。以只設定 `depthSnapshot` 或只設定 `depth@0ms` 分別呼叫 [group_config](../01_collector/runtime/redundancy.py#L84) 和 `expected_sources`，兩者都宣告可產生 quotes。[Output.ensure](../02_normalize_tardis/normalization.py#L117)也會為市場支援的所有類型建表頭。建議將「可影響該輸出」和「足以產出該輸出」分成兩個查詢。Binance quotes 需要快照及增量，衍生品 ticker 要有欄位級來源狀態，OKX 聚合與逐筆要標明粒度。允許診斷時只收單一來源，但 03 要能區分未配置、來源不足、已配置但無事件、檔案遺失。

**分開呈現品質。** [01 的停止狀態](../01_collector/runtime/replicas/replica_monitor.py#L116)可能是 `observed_not_proven_complete`，運行中則沒有 `health_at_stop`。[02 報告](../02_normalize_tardis/replay_report.py#L66)將兩者列為需覆核，[最終品質判定](../02_normalize_tardis/normalization.py#L547)還納入固定來源限制和實際異常。分岔組和正常對照組因此都是 `complete + review_required`。可保留舊欄位，另按商品與類型列出處理結果、來源證據、映射異常、參考完整性和可驗收範圍。讓 [03 upstream 摘要](../03_compare/event_window.py#L61)帶出實際驗證水位、歷史切點及 mapper 指紋。遇到真正的簿缺口，標記受影響的 quotes 與時段，其餘成交仍能獨立評估。

### 建議分五批提交

| 順序 | 主要修改 | 合入前驗收 |
|---|---|---|
| 1 | 先把案例 1、2 各自轉為回歸測試和獨立修補。分開發布採集映像與離線 mapper。 | 分岔可復原或明確停報，真缺口不得假接。舊席無法領新增商品，配額和租約不分裂。 |
| 2 | 先統一右界算法，修案例 4、6。03 先做報告與 CSV 全檔計數驗證、錯誤隔離，修案例 7 的主要風險。 | 拒絕重疊及錯家族，合法空檔和截斷分開。查部分時窗不誤判。 |
| 3 | 擴充版本化收據、來源區間及歷史快照相容層，處理案例 3、5、8，補齊檔案摘要。 | 舊報告可讀，已凍結的來源範圍不受後續登記影響。保留歷史切點、首版與修訂的對照。 |
| 4 | 拆分模組、統一每日輸入解析和雙向摘要。 | 所有未涉及語義變更的 CSV 逐檔 SHA-256 相同。報告僅有預期新增欄位和版本差異。 |
| 5 | 先量測長期重播與對帳，再做分批修訂、暫存與索引改善。 | 保留全量重播作基準，對比列序、內容、缺口、修訂、耗時、峰值記憶體和暫存磁碟。 |

實作時遵循 [Step2 維護規則](../AGENTS.md)。凡改動 02 輸出語義或其共用函式，當次須重新連線核對同一上游 commit 的相關 mapper 和訂單簿程式，補記來源與有意保留的差異。[01 指紋](../01_collector/runtime/redundancy.py#L44)與 [02 指紋](../02_normalize_tardis/normalization.py#L34)都涵蓋 `common/*.py`。改動前先安排新舊映像相容及讀取順序，更新 02 的指紋清單，避免新增檔未列入或進行中的交接遇到版本不符。

### 適合分拆的程式與效能重點

| 模組 | 具體修改建議 | 必須維持的行為 |
|---|---|---|
| 01 [delivery.py](../01_collector/storage/delivery.py#L247) | 將 spool、原生副本決策、待寫輸出與復原、資料庫結構分開。讓 `MergeStore.ingest_ordered` 保持交易的唯一負責者。 | 游標、去重決策與待寫事件共同提交。沿用[寫入中斷](../tests/test_redundancy.py#L111)與[歸檔中斷](../tests/test_reliability.py#L110)案例，測試崩潰及重送。 |
| 01 [健康檢查](../01_collector/ops/capture_health.py#L35)、[狀態](../01_collector/ops/status.py#L175)、[交接](../01_collector/deploy/handover.py#L91) | 共用來源觀察值與原因碼。保留顯示、修復和停舊席的不同門檻。將 [GRT 靜默探測](../01_collector/runtime/network/quiet_quote.py#L10)變成指定來源的設定，預設仍只開現有商品。 | 區分程序有心跳、封段在前進、正式驗證水位落後。監看 `through_us` 停滯時扣除正常合併緩衝，探測回應不得寫成行情。 |
| 共用層與 [raw_history](../raw_history/lib/combine.py#L11) | 提取純粹的原生身分解碼、封段收據及來源枚舉介面。讓 [歷史轉檔](../raw_history/lib/output.py#L18)逐步減少對 01 內部實作的動態匯入。 | 歷史整併、即時 A/B 和可復原重播各自決定遇到問題要拒絕或記錄。共用原則用相同輸入驗證，保留各自的政策差異。 |
| 02 [normalization.py](../02_normalize_tardis/normalization.py#L204) | `Side`、`BookError` 放入 books 基礎模組，`Output` 管 CSV 和收據，獨立抽出輸入計畫、單筆映射與執行協調。CLI 直接匯入 replay_cli。 | 消除 [market_mapping](../02_normalize_tardis/market_mapping.py#L5)、[Binance worker](../02_normalize_tardis/binance_workers.py#L30) 對協調程式的反向匯入。保留各交易所獨有的重置、快照和時鐘處理。 |
| 03 [主程式](../03_compare/03_compare_tardis.py#L66)與[差異抽樣](../03_compare/export_pair_differences.py#L14) | 抽出序列選取、事件鍵正規化、統計與報告發布。兩個 CLI 共用這些函式，避免匯入另一個入口。 | `book_ticker` 保留快速路徑。用相同資料驗證記憶體、SQLite 與差異匯出的雙向未匹配數一致，涵蓋十進位等價值、空欄和重複列。 |

**效能建議依程式路徑推導，尚未做長期負載測試。**

1. [02 舊日重算](../02_normalize_tardis/normalization.py#L512)每個待修訂日再呼叫一次 replay。若凍結輸入共有 N 筆，另有 D 個修訂日，在沒有回退時會讀約 `(1+D) × N` 筆。優先把所有修訂日合併到第二次重播，分日輸出及核對，避免各日獨立重掃。下一步才考慮保存可驗證的狀態快照，涵蓋簿、待接增量、ticker 和去重狀態。120 秒接收餘量不能代替跨日暖機。
2. [BybitBooks](../02_normalize_tardis/books/bybit.py#L16)會把深度原文暫存到 session 結束或重置。[01 的邏輯 session](../01_collector/storage/delivery.py#L539)可以跨多次換批。先記錄每商品暫存峰值、失序比例和排序耗時。可先縮小暫存欄位，只有在能證明排序邊界時才提早輸出，否則保留完整重排。
3. [03 的事件日索引](../03_compare/event_window.py#L238)首次會掃描相關商品的所有名義日期。保留跨多日遲到發現能力，改為按新增或換版檔案預先建立摘要，讓差異匯出共用。大型警告清單可拆成摘要及帶摘要值的明細檔，避免 02 串流寫出後 03 又一次載入全部。

## 驗證範圍與重跑

**靜態範圍**　以基準 commit 的追蹤檔為準，對全部 Python 做語法樹盤點，沿資料流審查採集、部署與退役、歸檔、歷史發布、重播和對帳，並核對 Dockerfile、Compose、設定及三階段工作指引。01 有 41 個 Python 檔，02 有 18 個，03 有 6 個，common 有 13 個，raw_history 有 16 個。合計執行程式 94 檔、15,779 行，測試與基準程式 25 檔、7,355 行。另有 9 份隨附的 [TypeScript 參考檔](../02_normalize_tardis/reference/README.md)，逐檔 SHA-256 均能在本地核對紀錄找到。這是本地程式審核，沒有修改 mapper 或重新認證最新上游版本。

**本機驗證**　Python 3.12.1、aiohttp 3.14.5。下列命令從 `tardis_sample/step2/` 執行，對應基準版本及本目錄的審核附件。測試資料由套件和暫存目錄建立，部分採集測試使用本機回環連線。重現程式使用正式讀寫路徑的函式和既有測試工廠，只在臨時目錄建立資料，結果 JSON 印到標準輸出。刻意觸發的告警會出現在標準錯誤。它列出觀察值，程式結束碼不代表問題已修正。

```bash
python3 -B 01_collector/01_collect.py plan
python3 -B -m unittest discover -s tests
python3 -B -m unittest discover -s 02_normalize_tardis/tests
python3 -B -m unittest discover -s raw_history/tests
python3 -B review/reproduce.py
```

| 驗證項目 | 結果 |
|---|---|
| 既有測試 | 230 + 26 + 37，共 293 項通過 |
| 八個離線案例 | 連跑兩次，輸出的觀察值 JSON 完全一致 |
| 既有 Binance 三分鐘樣本 | `01_collector/output/raw/binance-3min-1YzRNr/binance`，run `20261204T130737Z-e605251b`，已停止的 schema v3 歸檔。482,994 筆原文，453,041 列 CSV。 |
| 02 單、雙 Binance worker | 各自寫入新暫存目錄。兩份及原有 `02_normalize_tardis/output/binance-3min-1YzRNr/binance` 的 32 份 CSV 逐檔 SHA-256 相同。報告無讀取警告，有 22,359 次 `duplicate_trades` 和 4 次 `off_book_trades` 標記，整批仍為 `review_required`。 |
| 03 內部一致性 | 以兩次重播互比，2 個程序、`book_ticker` 鍵額度 1,000。28 組有資料，4 組清算雙側皆空。成交內容相同 69,499 個 ID，其他類型精確匹配 383,542 列。 |

**限制**　沒有啟動新的真實採集、部署或操作 server，也沒有用相同日期的 Tardis 資料驗證五家全日覆蓋。上述固定資料能確認程式分支與後果，無法推估正式環境受影響的商品數、持續時間或漏報率。正式驗收應固定相同原文、驗證水位、事件窗與參考版本，逐市場和類型比較兩側分母、內容及異常樣本。
