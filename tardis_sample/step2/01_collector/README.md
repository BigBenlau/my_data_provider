# 01 原生行情採集

從專案根目錄執行以下命令。第一行預覽訂閱，第二行啟動採集。主機需要 Python 3.10+、Docker Engine 與 Compose v2。程式和依賴由目前 checkout 建置。

```bash
python3 tardis_sample/step2/01_collector/01_collect.py plan
python3 tardis_sample/step2/01_collector/01_collect.py
```

## 收集範圍

[settings.json](settings.json) 的 `tokens` 是全市場共用的基礎幣，`markets` 列出每個現貨或衍生品市場的原生頻道。修改這兩項即可改下一批的訂閱。各 adapter 負責交易所端點、來源參數及商品命名。以 GRT 為例，Binance、Bybit 使用 `GRTUSDT`，OKX 現貨用 `GRT-USDT`，永續用 `GRT-USDT-SWAP`，Coinbase 用 `GRT-USD`，Upbit 用 `KRW-GRT`。

| 交易所 | 市場 ID | 四幣的商品 × 頻道組合 | 每席 WS 連線組數 |
|---|---|---:|---:|
| Binance | binance、binance-futures | 48 | 27 |
| Bybit | bybit-spot、bybit | 32 | 24 |
| OKX | okex、okex-swap | 48 | 34 |
| Coinbase | coinbase | 12 | 9 |
| Upbit | upbit | 8 | 6 |

表中組合包含 REST。是否實際收到每個來源，要查該批的收訊紀錄。特定作業可用 `--markets` 和 `--symbols` 縮小設定範圍，例如 `01_collect.py plan --markets okex-swap upbit --symbols GRT`。兩個選項同樣適用於 `start`。

## 啟動到歸檔

1. `start` 保存設定快照並啟動兩個 Compose 專案。五家各有 A/B 和一個固定合併器，平時共 15 個容器。每日只換十個採集席位。[啟動器](deploy/launch.py) · [Compose](deploy/compose.yaml)
2. 每組 WebSocket 約 600 秒更新一次，各組及 A/B 錯開。候選線完成訂閱且每個常態來源有本次 session 的首筆持久寫入才接手。清算等稀疏來源查訂閱與心跳。候選逾時保留原線。輪換時同交易所所有席位共用一份請求租約、限流與冷卻狀態。[換線](runtime/network/ws_rotation.py) · [排程](runtime/network/rest_schedule.py)
3. 每席先寫獨立 spool，預設每 60 秒發布封段與 SHA-256。合併器每輪完成後預設等 30 秒，有積壓會接續處理。只讀已封段且經過 180–300 秒緩衝的資料，預設 300 秒。各路預讀一筆，以已確認接收水位及席內交付順序交錯合併。每批最多 2,048 筆或 16 MiB，單筆過大時單獨提交。[封段](storage/segments/worker.py) · [合併](storage/segments/merge.py)
4. `來源 run_id / 席位 / delivery_sequence` 定位輸入，`市場 / 商品 / 原生 channel / 事件 ID` 加內容摘要辨別副本，正式 `seq` 跨採集批次遞增。單席資料直接保存。相同可靠 ID 的每種內容各一份，保留最早的原文及接收時間。批量訊息按成員比對，缺可靠 ID 者逐筆保留，REST 用 `request_id`。[副本規則](runtime/replicas/replica_protocol.py)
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

主機 cron 每五分鐘執行 `rotate`，滿 24 小時啟動新 A/B。新舊席位共用合併器，所有重疊段都參與排序。每家獨立核對接手證據，兩個新席位即使全是副本，能指出已驗證的正式序號亦可接手。舊席正常封尾、等待緩衝、排空並核對 spool 後移除舊容器及暫存庫。02 一直讀 `output/raw/merged/<交易所>`，簿和 ticker 在換批時延續。[部署及回收指令](deploy/DOCKER_DEPLOYMENT.md#定期輪換與磁碟回收)

首次接手舊版時，原歸檔仍是歷史資料的一部分，請保留原目錄。舊檔不重寫。交接期的 `archive_ref` 指向原收據和原序號，若新線先到且文字不同，`raw_patch` 還原最早原文。用 02 或 `common.raw_reader.read_records` 可直接讀回完整行情。[舊版接手](storage/segments/predecessor.py) · [歷史引用](../common/legacy_archive.py)

## 健康與缺口

Docker 每 30 秒檢查 A/B 和合併器，啟動期過後連續 3 次失敗才標記 `unhealthy`。單席 WebSocket 重連時，若另一席同市場、商品、頻道的訂閱有效，且近期行情已落盤，從首次觀察到失聯起給 60 秒寬限。重試握手沿用同一個起點。雙路失聯、心跳過期、寫盤停滯和 REST 逾期會在當次探針列出。各群組的定期換線獨立於健康修復。[健康檢查](ops/capture_health.py) · [受控修復](ops/ws_health.py)

持續的單路故障先由 worker 重連，探針也可開一組候選 WebSocket，驗證候選與另一席的行情都已落盤再換線。只有整席心跳超過 3 倍 `worker_timeout`（預設 60 秒），且對席所有 WebSocket 訂閱和常態來源的持久收訊通過檢查，才允許該席正常退出交給 Docker 重啟。單次程序生命週期最多請求一次。[部署與故障處理](deploy/DOCKER_DEPLOYMENT.md#健康告警與重啟)

固定入口 `_state/archive-health.json` 的 `verified_through_seq` 表示最近完成的一輪已驗證到哪筆。長輪次另在 `_state/archive-progress.json` 記錄當批已完成的工作，探針以此判斷作業是否停滯。`merged_sequence_gaps` 依來源列出 `pending` 和 `uncovered`。空物件表示當前有前序證據的來源未登記缺口。沒有可靠前序的頻道仍需獨立資料對帳。

用 `docker logs <容器>` 查看固定 A/B 和合併器的運行日誌，`docker inspect -f '{{.LogPath}}' <容器>` 可查主機上的實際路徑。主機上的 `ops/container_logs.py cleanup` 核對後直接回收退役容器。需要匯出日誌分析時，另外執行 `ops/container_logs.py collect`。[日誌位置、回收條件與排程](deploy/DOCKER_DEPLOYMENT.md#收集歷史日誌與回收容器)

已識別的發布欄位變體按 UTC 分鐘、市場、原生頻道與類型彙總為 INFO `variant_summary`。兩個原文版本與衝突序號仍可追查。取得完整序號鏈時記 INFO `single_path_gap_covered`，未覆蓋的缺口記 ERROR `uncovered_sequence_gap`，其他內容衝突按事件記錄。[部署、觀察與收尾命令](deploy/DOCKER_DEPLOYMENT.md)
