# 01 原始採集工作指引

目標是把五家交易所的原生行情保存成 02 可重播的 JSONL。對一筆缺失或重複的行情，要能追到它的市場、商品、原生頻道、來源 session、接收時間及 run 內合併器提交的原始序號。採集規則與測試均沿用 [step2 共用規則](../AGENTS.md)。

## 輸入、產物與責任

- 預設 Compose 為每家啟動兩個 `01_collect.py capture` 席位及一個 `merge-once --follow` 合併器。直接執行入口會啟動五家。以本次 run 的 `manifest.json` 核對實際商品、頻道與版本。規劃新 run 時查看預設配置。[入口](01_collect.py) · [設定](settings.json) · [啟動與部署](README.md)
- 採集批次目錄為 `01_collector/output/raw/<批次>/<交易所>/`。02 使用 `01_collector/output/raw/merged/<交易所>/` 的 `manifest.json` 及完整的 `archive/`，首次升級另保留 predecessor 引用的舊歸檔，內含 `catalog.sqlite` 與每個 UTC 接收日一個混合 JSONL.gz。[儲存與部署說明](deploy/DOCKER_DEPLOYMENT.md)
- 01 保存原生欄位、原始時間單位與本機接收時間，依 **UTC 接收日** 分段。可觀察序號缺口並要求 REST 快照。訂單簿接合、成交方向與類別映射、衍生品欄位合併及 CSV 輸出語義交給 02。

## 改訂閱時逐市場核對

| 交易所 | 現貨／期貨市場 ID | 必查的原生來源 |
|---|---|---|
| Binance | `binance`／`binance-futures` | 成交用 `trade`，原生一檔用 `bookTicker`。完整深度為現貨 `depth@100ms`、期貨 `depth@0ms`，兩者都要採集 REST 快照 `depthSnapshot`。期貨另核對 `ticker`、`markPrice@1s`、`openInterest`、`forceOrder`。 |
| Bybit | `bybit-spot`／`bybit` | 成交、一檔、深度分別用 `publicTrade`、`orderbook.1`、`orderbook.50`。永續另有 `tickers` 與 `allLiquidation`。 |
| OKX | `okex`／`okex-swap` | 新版用 business 端點的 `trades-all` 收逐筆成交，一檔與深度分別用 `bbo-tbt`、`books`。永續另核對 `tickers`、`mark-price`、`funding-rate`、`open-interest`、按標的訂閱的 `index-tickers`，以及按 SWAP 市場訂閱、按商品歸屬的 `liquidation-orders`。舊 run 的 `trades` 是聚合成交。 |
| Coinbase | `coinbase`（現貨） | `matches`、`ticker`、`level2_batch` 分別提供成交、原生一檔與分批深度。保留 ticker 序號以及各路 L2 的 session。 |
| Upbit | `upbit`（現貨） | `trade` 與 `orderbook` 分別提供成交及完整訂單簿快照，可用 `sequential_id` 回查成交。 |

## 固定檢查

1. **連線與來源。** 按市場、商品及頻道查訂閱確認、首筆行情與最近事件。用心跳時間查程序是否仍在更新，用已提交的原生事件確認雙路是否曾收到同一筆行情。重連或換線時核對新舊 session、順序及未覆蓋區間。Binance 深度補快照與 OI 輪詢需考慮共用 REST 配額及限流。[連線與排程](runtime/network/) · [副本監控](runtime/replicas/replica_monitor.py)
2. **副本與歧義。** 以市場、商品及頻道隔離身分。相同強身分、相同原生內容可消除副本。只有 Binance 現貨與 USDⓈ-M trade 比對時略去 data.E。同身分不同內容保留兩份及衝突標記。批次部分重疊時逐成員處理，保留批次位置。缺可靠身分的 ticker／清算保留 `identity_unverified`。原生序號是否連續，依該頻道協議判斷。[身分與拆批](runtime/replicas/replica_protocol.py)
3. **落盤與恢復。** worker 應先持久化 spool。追查席位封段、合併器保存決策及游標、每日檔落盤、讀回驗證及回收封段的先後順序。用重送、崩潰及磁碟故障案例檢查已提交事件的筆數與內容。固定 A/B 的正式重播使用已驗證的每日混合 JSONL。[交付與儲存](storage/delivery.py) · [儲存回歸](../tests/test_group_storage.py)
4. **判定哪一天能交付。** 在每個 run 核對 `manifest.json` 的 schema 與狀態。固定 A/B 運行中查兩席 `workers/{A,B}/health.json`、`sealed.json` 與 `_state/archive-health.json`。結案後查 `missing_required_sources` 與靜默的選用來源。先列各所可讀的封段日期，再取五家的交集。目錄跨午夜、檔案涵蓋 24 小時或 `status=running`，單獨都不足以證明當天每條來源完整。回報日期時寫明已驗證的封段與尚有疑義的來源。
5. **查到差異後。** 從 03 樣本取一筆異常與同時段一筆已匹配的對照，查兩個 run（若有）、相鄰接收日及封段。用實際重播帳號確認連結最終位置及讀取權限，分別記錄失效連結、冷盤未掛載或權限不足。修改訂閱或新增來源後，用新採集時段驗證，並列明生效的 run。

## 驗收入口

以下命令從 `tardis_sample/step2/` 執行。第一條列出五家的配置與分組，其餘用本機固定輸入核對。[部署指令](deploy/DOCKER_DEPLOYMENT.md)

```bash
python3 01_collector/01_collect.py plan
python3 -m unittest discover -s tests -p 'test_collector_defaults.py'
python3 -m unittest discover -s tests -p 'test_channel_archive.py'
```
