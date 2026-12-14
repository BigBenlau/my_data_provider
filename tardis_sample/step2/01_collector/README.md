# 01 原生行情採集

從專案根目錄執行以下命令。第一行預覽訂閱，第二行啟動採集。主機需要 Python 3.10+、Docker Engine 與 Compose v2。首次啟動使用目前 checkout 的程式和建置設定。

```bash
python3 tardis_sample/step2/01_collector/01_collect.py plan
python3 tardis_sample/step2/01_collector/01_collect.py
```

## 版本交接與保護快照

- 共用出口仍共用配額、冷卻和租約。Binance 每個市場最新的完整 exchangeInfo 原文獨立保存在排程目錄的 exchangeInfo-市場.json.gz。排程庫只存限額與訂閱商品的規格，避免整份規格佔用共用交易。每個 worker 只可領取自己配置內的輪詢、快照和接手任務。擴充訂閱之前先將交接兩側更新至支援此篩選的程式版本。不同映像共用排程時，舊映像不會自動取得新保護。
- 同一市場及商品的原生深度分岔留下序號證據後，保護快照沿用排程器配額，對同一來源合併請求並設 60 秒冷卻。價量匯合與 quotes 是否可發由 02 判斷。
- 可在 settings.json 的 redundancy 物件中指定 `quiet_quote_symbol`。省略沿用 `GRTUSDT`，可改為已訂閱的 Binance 現貨大寫商品，設為 null 即停用。靜默探測結果只作健康證據。
- 備份靜態批次時連同 manifest 及完整 archive 目錄一起保存。catalog.sqlite 的 configurations 與 prefixes 在發布已驗證水位時記錄批次設定和正式序號。若部署了歷史視圖，另保留該版本的 history、切點與對應 live 歸檔。詳見 [跨階段契約](../review/ACCEPTANCE.md)。

## 收集範圍

[settings.json](settings.json) 的 `tokens` 是全市場共用的基礎幣，`markets` 列出每個現貨或衍生品市場的原生頻道。修改這兩項即可改下一批的訂閱。各 adapter 負責交易所端點、來源參數及商品命名。以 GRT 為例，Binance、Bybit 使用 `GRTUSDT`，OKX 現貨用 `GRT-USDT`，永續用 `GRT-USDT-SWAP`，Coinbase 用 `GRT-USD`，Upbit 用 `KRW-GRT`。

| 交易所 | 市場 ID | 四幣的商品 × 頻道組合 | 每席 WS 連線組數 |
|---|---|---:|---:|
| Binance | binance、binance-futures | 48 | 12 |
| Bybit | bybit-spot、bybit | 32 | 8 |
| OKX | okex、okex-swap | 48 | 12 |
| Coinbase | coinbase | 12 | 3 |
| Upbit | upbit | 8 | 2 |

每席共 136 路 WebSocket 來源，分成 37 組。另有 Binance 8 路深度快照和 4 路 Open Interest，由兩席共用 12 路 REST 任務。是否實際收到每個來源，要查該批的收訊紀錄。特定作業可用 `--markets` 和 `--symbols` 縮小設定範圍，例如 `01_collect.py plan --markets okex-swap upbit --symbols GRT`。兩個選項同樣適用於 `start`。

## 啟動到歸檔

1. `start` 保存設定快照並分開管理採集及合併專案。五家各有 A/B 和一個固定合併器，平時共 15 個容器。每日只換十個採集席位。[啟動器](deploy/launch.py) · [Compose](deploy/compose.yaml)
2. 同一市場、頻道、端點和查詢參數的商品共用連線，按交易所限制切組。Binance 期貨一檔拆出 BTC，期貨深度另拆出 BTC 和 ETH。健康時持續使用，Binance 在連線存續 23 小時 40 至 50 分鐘間錯峰建立候選。候選失敗保留現役。A/B 共用退役許可及出口配額。[分組](runtime/redundancy.py) · [換線](runtime/network/ws_rotation.py) · [排程](runtime/network/rest_schedule.py)
3. 每席先寫獨立 spool，預設每 60 秒發布封段與 SHA-256。合併器每輪完成後預設等 30 秒，有積壓會接續處理。只讀已封段且經過 180–300 秒緩衝的資料，預設 300 秒。各路預讀一筆，以已確認接收水位及席內交付順序交錯合併。每批最多 2,048 筆或 16 MiB，單筆過大時單獨提交。[封段](storage/segments/worker.py) · [合併](storage/segments/merge.py)
4. `來源 cohort_id / 席位 / delivery_sequence` 定位輸入，`市場 / 商品 / 原生 channel / 事件 ID` 加內容摘要辨別副本，正式 `seq` 跨採集批次遞增。單席資料直接保存。相同可靠 ID 的每種內容各一份，保留最早的原文及接收時間。批量訊息按成員比對，缺可靠 ID 者逐筆保留，REST 用 `request_id`。[副本規則](runtime/replicas/replica_protocol.py)
5. Binance 現貨與 USDⓈ-M `trade` 只有 `data.E` 不同時合併。原文保留最早版本的 E，T、價量、方向、X 及其他欄位仍參與比對。其他頻道的發布時間沿用各自規則。真正的內容衝突記錄變動欄位和兩側序號。[提交與衝突](storage/delivery.py)
6. 每家每個 UTC 接收日一個混合 gzip。核對遊標、筆數、連續序號、成員和原文摘要後才能刪 worker 原檔。全是副本也會重驗先前歸檔。最近摘要須等相關輸入全部處理過首次接收時間加十分鐘，且歸檔已驗證才分頁回收。更晚的舊成交仍保存，可確定延遲時記 `late_trade`。沒有歷史指紋時無法證實它是重送。[歸檔](storage/archive/channels.py) · [限時索引](storage/window.py)

## 目錄及換批

以下路徑相對於 `01_collector/output/raw/`，其他四家結構相同。

```text
merged/binance/
  manifest.json                   固定歸檔身分及首次接手的前批引用
  archive/catalog.sqlite          正式序號、已驗證水位、成員位置與摘要
  archive/YYYY-MM-DD.jsonl.gz     按 UTC 接收日期混合歸檔
  _state/merge.sqlite             近期摘要、交付進度、異常及彙總
  _state/archive-health.json      最新一輪的進度與資源用量
  inputs/<批次>/                  實體採集目錄、兩席 workers/ 和 _spool/
<批次>/binance                    指向對應 inputs/<批次> 的相對連結
<批次>/release.json               worker 專案、固定合併專案及設定指紋
```

正式歸檔 manifest 的 `run_id` 對應採集端的 `archive_id`。採集端的 `run_id` 代表程式與實際設定版本，每天重建 A/B 只換 `cohort_id`。每個 worker 重啟另記 `worker_generation`，每次連線另記 session。正式原文保留 `source_run_id`、`source_cohort_id`、席位與原始交付序號。舊資料以原 run 作為 cohort。資料夾名稱只是部署目錄，不能作為每家交易所的採集版本。

每輪由 [部署入口](deploy/controller.py) 先保存並驗證主機程式及 Docker 建置來源。交接期間可更新 checkout，原排程使用該輪固定版本續跑。沒有交接中的批次時，採集指紋變更會在下次 cron 自動建置並開始新版交接，沿用現役設定。保留 `output/.rotate-versions/` 及 `output/raw/.rotation.json`，詳見 [日常更新與交接版本](deploy/DOCKER_DEPLOYMENT.md#日常更新與交接版本)。

主機 cron 每分鐘執行 `rotate`，各家滿 24 小時後依次啟動新 A/B，至少重疊收訊十分鐘。新舊席位共用合併器，所有重疊段都參與排序。每家獨立核對接手證據，兩個新席位即使全是副本，能指出已驗證的正式序號亦可接手。舊席正常封尾、等待緩衝、排空並核對 spool 後移除舊容器及暫存庫。02 一直讀 `output/raw/merged/<交易所>`，簿和 ticker 在換批時延續。[部署及回收指令](deploy/DOCKER_DEPLOYMENT.md#定期輪換與磁碟回收)

首次接手舊版時，原歸檔仍是歷史資料的一部分，請保留原目錄。舊檔不重寫。交接期的 `archive_ref` 指向原收據和原序號，若新線先到且文字不同，`raw_patch` 還原最早原文。用 02 或 `common.raw_reader.read_records` 可直接讀回完整行情。[舊版接手](storage/segments/predecessor.py) · [歷史引用](../common/legacy_archive.py)

## 健康與缺口

從 `tardis_sample/step2` 執行 `python3 01_collector/01_collect.py status`。加 `--exchange binance` 看單家，`--watch 10` 每十秒刷新，`--json` 讀取每路證據。此指令僅讀既有健康檔及 Docker 狀態。兩代交接時請先讀[升級及恢復步驟](deploy/DOCKER_DEPLOYMENT.md#已有兩代同時採集)。

| 交易所 | 主動探測與訂閱 | 每秒 / 每五分鐘握手預算 |
|---|---|---|
| Binance | 回應服務端 Ping。入站靜默 45 秒才探測。現貨、期貨共用預算 | 4 / 240 |
| Bybit | 每 20 秒一次 JSON ping | 5 / 400 |
| OKX | 靜默 20 秒才送文字 ping。trades-all 走 business，清算按 SWAP 訂閱 | 2 / 450 |
| Coinbase | 僅 matches 附帶 heartbeat。各線靜默 45 秒才探測 | 5 / 300 |
| Upbit | 靜默 60 秒才探測。二進位行情確認訂閱 | 3 / 300 |

各家均原樣回覆服務端 Ping。每條線只有一個待確認探測。逾期先核對有無新行情落盤，仍在收訊時再確認一次。持續異常先建候選。候選至少觀察 10 秒，可配對的活躍來源需有三個共同的已落盤原生事件，無可靠 ID 時查兩側各自的持久進度。快照型深度須確認本次快照。對照席也斷線時依本線收訊、持久進度及可得的更新鏈復原。靜默的常態商品仍需本會話曾有持久行情，清算依訂閱及近期控制回應或合法推播判斷。[心跳](runtime/heartbeat.py) · [候選證據](ops/ws_health.py)

上表是本機預算，另受端點限制及 429 冷卻約束。五分鐘窗口內，共同失效、單席失效、新批或一般到期更新、非必要維護可用比例分別為 100%、90%、75%、60%。接近硬期限會提升優先級。過渡期間維持舊版 150 次，雙寫舊用量鍵，同一窗口取最大值。最後舊席退出再過 300 秒才解除。更改上限不重置既有用量。[配額](runtime/network/handshake.py)

每個「市場／商品／原生頻道」獨立判斷 A/B 覆蓋。`healthy` 表示已確認訂閱且近期行情已落盤。對清算等稀疏來源，已訂閱且近期有控制活動可記為 `quiet`。按事件推送的來源若雙席已訂閱且均暫無新行情，也可列為 `quiet`。`suspect` 正在確認傳輸，`recovering` 正在驗證候選連線。

| 通報 | 如何判讀 |
|---|---|
| 單席降級 `degraded` | 只有 A 或 B 能提供該來源的有效證據。例如 A 訂閱未確認，B 的行情持續落盤，此時仍可由 B 歸檔。 |
| 共同失效 `uncovered` | A、B 同時缺乏該來源所需的證據。例如兩席都斷線，或深度行情在兩席都超過落盤時限。這段期間有漏收風險，實際缺口查原生前序或獨立行情。 |

`status` 的 `Down` 是所選批次當下處於 `uncovered` 的來源數。`DownAll` 合計重疊的兩批仍無覆蓋的來源，`Pending` 顯示待更新的程式指紋。用 `--json` 讀取完整身分、combined_coverage、各席 depth、落盤延遲 disk_lag_ms、各組最後連線錯誤及 snapshots。配額資料查詢逾時會標記 telemetry_error，心跳仍可發布。日誌每分鐘彙總，狀態轉換另記來源、時間與 A/B 交付序號。合併後查 `_state/merge.sqlite` 的 `coverage_changes.details` JSON，依 `current` 統計進入該狀態的次數，以 `end - start` 計算 `previous` 的持續時間。同一來源恢復後又降級會再計一次，多個商品共用一條斷線也可能同時各計一次。換批暖機時可能只留下離開初始狀態的紀錄。整台機器、磁碟或共同網絡故障仍可能造成不可恢復的缺口。

[即時序號檢查](runtime/network/depth_watch.py) 每路只保留最近 4,096 條序號邊，發現異常才向對席核對已提交序號，等待約 1.5 秒。共同斷鏈會立即提高握手優先級。Binance 經共用 REST 租約請求快照，OKX 候選必須有已落盤快照及後續接合增量。depth_recovered 只代表恢復接收可接合的更新，歷史缺口另列，L2 一律由 02 重建。

合併器另行檢查原生更新鏈。Binance 期貨與 OKX 可沿 A/B 提供的不同前序路徑接到終點，Binance 現貨深度可用重疊的更新範圍銜接。升級後首次檢查會重核工作索引仍有終點證據的既有缺口。索引已回收的歷史區間須用正式歸檔核對。

Binance 期貨 `depth@0ms` 由 WebSocket 推送。當合併次序在 A/B 的分岔間跳轉，例如 A 是 `100→110→130`、B 是 `100→115→130`，合併器會核對兩端能否分別沿原生 `pu→u` 回到共同前序、再走到共同後繼。通過後，`fork_proofs` 留下兩個錨點並記錄 `merged_depth_fork_covered`。缺少接合證據仍保留缺口。REST 深度快照提供後續重建起點。逐商品核對過去的告警可使用 `raw_history depth-gaps`。[歷史複核命令](../raw_history/README.md)

Binance 現貨 `GRTUSDT/bookTicker` 只在最佳買賣價或掛量變動時推送。兩席已有本會話落盤報價、連線仍活躍時，60 秒靜默先觀察。達 180 秒，各席在原 WebSocket 查訂閱清單。達 300 秒，透過共用限額查一次 REST 最佳買賣價量，各席各自對照最後落盤的四個值。持續靜默時重做查核。相同報價支持當下市場安靜，兩次取樣之間的完整度仍需其他行情佐證。[Binance 一檔推送](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md#individual-symbol-book-ticker-streams) · [REST 最佳買賣報價](https://github.com/binance/binance-spot-api-docs/blob/master/rest-api.md#symbol-order-book-ticker)

在 `status --exchange binance --json` 的 `coverage` 可查兩席原因。`listed_quiet` 表示訂閱清單含該商品，`verified_quiet` 表示當前價量也一致。`quote_unavailable` 表示 REST 證據待確認。若訂閱已消失、名單查詢逾時，或兩次獨立比價相隔至少 10 秒仍與同一筆落盤報價不符，健康檢查器可啟動該組候選。候選的查詢提前到靜默 30／60 秒，且必須先收到自身會話的真實 GRT 行情。所有診斷回覆僅供健康判斷。

Docker 每 30 秒檢查 A/B 和合併器，啟動期過後連續 3 次失敗才標記 `unhealthy`。單席 WebSocket 重連時，若另一席同市場、商品、頻道的訂閱有效，且近期行情已落盤，從首次觀察到失聯起給 60 秒寬限。重試握手沿用同一個起點。雙路失聯、心跳過期、寫盤停滯和 REST 逾期會在當次探針列出。每席約每 5 秒更新健康檔，雙席同時失去覆蓋時優先恢復。[健康檢查](ops/capture_health.py) · [受控修復](ops/ws_health.py)

持續的單路故障先由 worker 重連，探針也可開一組候選 WebSocket，驗證候選與另一席的行情都已落盤再換線。只有整席心跳超過 3 倍 `worker_timeout`（預設 60 秒），且對席所有 WebSocket 訂閱和常態來源的持久收訊通過檢查，才允許該席正常退出交給 Docker 重啟。單次程序生命週期最多請求一次。[部署與故障處理](deploy/DOCKER_DEPLOYMENT.md#健康告警與重啟)

固定入口 `_state/archive-health.json` 的 `verified_through_seq` 表示最近完成的一輪已驗證到哪筆。長輪次另在 `_state/archive-progress.json` 記錄當批已完成的工作，探針以此判斷作業是否停滯。`merged_sequence_gaps` 依來源列出 `pending` 和 `uncovered`。空物件表示當前有前序證據的來源未登記缺口。沒有可靠前序的頻道仍需獨立資料對帳。

用 `docker logs <容器>` 查看固定 A/B 和合併器的運行日誌，`docker inspect -f '{{.LogPath}}' <容器>` 可查主機上的實際路徑。主機上的 `ops/container_logs.py cleanup` 核對後直接回收退役容器。需要匯出日誌分析時，另外執行 `ops/container_logs.py collect`。[日誌位置、回收條件與排程](deploy/DOCKER_DEPLOYMENT.md#收集歷史日誌與回收容器)

已識別的發布欄位變體按 UTC 分鐘、市場、原生頻道與類型彙總為 INFO `variant_summary`。兩個原文版本與衝突序號仍可追查。取得完整序號鏈時記 INFO `single_path_gap_covered`，未覆蓋的缺口記 ERROR `uncovered_sequence_gap`，其他內容衝突按事件記錄。[部署、觀察與收尾命令](deploy/DOCKER_DEPLOYMENT.md)

## 本機負載驗證

2026-12-08 以本機 `binance-3min-1YzRNr` 的 2026-12-04 日檔重播。每次讀取 482,871 筆 WS，依連線配置分派到獨立佇列，再走實際的解碼、商品路由和 SQLite spool。每個方案的每路原文及順序摘要都相符。相同速度的三個方案同時執行。P99 在各組每 32 筆取樣一次，從原始接收時間推算的目標時刻計至解碼派送完成。CPU 秒包含讀取、解壓和排程，RSS 為程序峰值，佇列峰值為單組最高筆數。固定步調輸入涵蓋讀檔及寫盤成本，未測量外部網絡延遲或交易所吞吐極限。

| 播放速度 | Binance 分組 | 筆／秒 | CPU 秒 | RSS MiB | 收訊佇列峰值 | spool 峰值 | P99 毫秒 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 原速 | 27 | 2,698 | 36.23 | 101.4 | 103 | 2,542 | 5.43 |
| 原速 | 12 | 2,698 | 36.23 | 101.7 | 111 | 2,512 | 5.37 |
| 原速 | 9 | 2,698 | 35.99 | 100.8 | 112 | 1,154 | 5.35 |
| 六倍 | 27 | 16,185 | 13.05 | 124.5 | 224 | 7,257 | 70.92 |
| 六倍 | 12 | 16,185 | 13.06 | 124.6 | 224 | 8,257 | 67.44 |
| 六倍 | 9 | 16,185 | 13.00 | 125.7 | 242 | 7,890 | 66.52 |

三種分組使用相同收訊實作。這組數據沒有顯示顯著的 CPU 或記憶體下降。12 組保留高頻商品的故障隔離，六倍速時 spool 峰值較高，需留意正式環境寫盤速度。此批原文由更新前後的 02 分別處理，32 份相對路徑相同的 CSV 共 453,041 列，逐檔 SHA-256 一致。

從 Step2 目錄以本機樣本重現，樣本不隨原始碼發布。

```bash
sample=01_collector/output/raw/binance-3min-1YzRNr/binance/archive/2026-12-04.jsonl.gz
for speed in 1 6; do
  for mode in previous planned dense; do
    python3 tests/bench_capture.py "$sample" "$mode" "$speed" &
  done
  wait
done
python3 -m unittest discover -s tests
python3 -m unittest discover -s 02_normalize_tardis/tests
```

五家本機 WebSocket 測試涵蓋同線四商品路由、ACK、協議 Pong 和 Upbit 二進位訊息。另做約 30 秒外部連線短測，本機對五家均被重置，沒有取得可用行情。Docker Compose 已透過 `config` 展開核對掛載及程式指紋，交接故障測試以模擬 Docker 操作跑實際檔案和 SQLite。實際網絡、容器、30 分鐘穩態及每日輪換需在 server 驗收。
