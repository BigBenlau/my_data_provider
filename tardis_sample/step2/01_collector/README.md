# 01 原始行情採集

Binance、Bybit、OKX、Coinbase、Upbit 各自使用兩個固定 worker 和一個合併器。兩個 worker 獨立收訊、封段，共用該交易所的 REST 租約及出口配額。合併器在背景讀取 A/B 封段，依市場、原生 channel 與 UTC 接收日發布壓縮 JSONL。02 直接讀交易所的 run 根目錄。[Compose](deploy/compose.yaml) · [02 重播](../02_normalize_tardis/README.md)

固定席位的 `manifest.json` 用 `capture_end_us_exclusive` 表示兩席最後停收的右界，`finalized_us` 記錄驗證、回收及收尾完成的時間。兩者之間可以有數分鐘等待。合併器先處理成熟原文，再維護歷史去重索引。預設每頁 4,096 筆、每輪軟時間預算 5 秒，可用 `redundancy.index_maintenance_seconds` 調整。有到期積壓時常駐程序約 5 秒後續跑。頁面游標與固定上界保存在 `_state/merge.sqlite`，跨程序重啟可續掃。檢查 `_state/archive-health.json` 的 `index_maintenance` 可看掃描、已解除熱盤佔用、受保護、冷盤搬移筆數和最早待搬的接收時間。[合併收尾](storage/segments/merge.py) · [索引維護](storage/archive/retention.py)

## 啟動五家固定 worker

首次部署可從專案根目錄進入 Step2，在持久本機磁碟建立新批次，記下 `DATA_ROOT` 供重啟使用。伺服器上若已有採集器運行，請依更新指南設定商品與配額，並行驗證新版後再逐家停止舊批次。[伺服器更新與配置](deploy/DOCKER_DEPLOYMENT.md#伺服器更新與配置)

```bash
cd tardis_sample/step2
export DATA_ROOT="$(python3 01_collector/01_collect.py new-run)"
export BUFFER_SECONDS=300
export COMPOSE_FILE=01_collector/deploy/compose.yaml
docker compose --profile build build collector
docker compose up -d binance bybit okx coinbase upbit
docker compose ps
```

服務 `binance` 是該家的合併器，Compose 同時啟動它依賴的 `binance-a`、`binance-b`。其餘四家使用相同命名。每家只掛載自己的資料目錄。Docker 會重啟退出的程序。獨立的 healthcheck 讀取 worker 心跳、WS 訂閱、具靜默門檻的行情收訊、共享 REST 任務的成功時間，以及合併器最近進度。Docker 會把檢查失敗顯示為 `unhealthy`，供部署監控告警。[健康檢查](ops/capture_health.py)

Compose 為 A/B 各自啟用 `--repair`。同商品有一席停滯、另一席連續兩次巡檢都取得新的持久行情時，檢查器只給停滯席開候選 WS。核對全組訂閱及已寫盤樣本後才提升候選。有原生身分的來源預設要求三個共有 ID；缺可靠身分的來源只能驗證兩邊各有多筆行情。驗證失敗或超時會撤回候選。兩路同時靜默時，活躍來源告警，清算可持續等待；磁碟停滯單獨告警。若程序心跳長期失聯且對席持續健康，Docker 內的探針只會對自己這一代的 worker 要求正常退出。心跳持續失聯且正常退出未獲確認時，狀態為 `restart_unconfirmed` 並要求人工介入。巡檢決策保存於 `_state/ws-health.json`。手動執行不帶 `--repair` 可唯讀診斷。[單席修復](ops/ws_health.py)

## 封段、合併與歸檔

1. A/B 先各自寫入持久 spool，預設每 60 秒把已提交的本地序號寫到 `workers/A/`、`workers/B/`。寫檔後核對筆數、連續序號及 SHA-256，再發布 `.ready` 與席位的封段進度。每段的原始 JSONL 留在該席位，等待正式歸檔。
2. 合併器預設每 600 秒執行。每段從實際封段起等待 180–300 秒，預設 300 秒。合併時每席只向前看一筆，可跨越任意個已成熟封段。某席暫無可讀行時，以它已完整消費的接收時間水位約束另一席；相等時間也等到安全後才提交。未成熟或中斷的段保留在原位，重試由已提交的席位序號接續。沿用既有的原生事件身分、批次拆分與衝突保留規則，只對新正式記錄分配全 run 的 `seq`。暫停的席位、尚未封好的檔案或受損封段都不能授權清除原文。
3. 已封的正式 JSONL 依每行 `exchange`、`channel`、`local_timestamp` 的 UTC 日期分流。每個分區預設一天一檔，同一 channel 的多個商品共用分卷。已達 1 GiB 壓縮量時，下一個封段開新卷。每次追加一個可獨立校驗的 gzip 成員，讀者使用已提交的位元組範圍。
4. 歸檔器從磁碟解壓，按正式 `seq` 還原混合封段，核對筆數和整段原始位元組的 SHA-256。有綁定冷盤時也核對副本。資料和目錄同步完成後，提交歸檔收據和每日索引，再清理對應的混合暫存及 A/B 原檔。中斷後可重跑同一命令。首次驗證失敗會保留輸入，已發布但尚未清理的 worker 再次回收前會重新核對相關輸出。

```text
<run>/manifest.json
<run>/workers/A/00000000000000000001.jsonl
<run>/workers/A/00000000000000000001.ready
<run>/archive/catalog.sqlite
<run>/archive/2026-11-25/index.json
<run>/archive/2026-11-25/binance/binance_bookTicker_2026-11-25_p001.jsonl.gz
<run>/archive/2026-11-25/binance-futures/binance-futures_trade_2026-11-25_p001.jsonl.gz
```

`index.json` 列出分卷檔名、筆數、壓縮大小、首末序號及各 channel 計數。單一 channel 的相鄰序號可以有間隔。全 run 順序由 `archive/catalog.sqlite` 記錄的各封段與 gzip 成員共同還原。SQLite 保存索引及確認進度，正式行情保存在可直接解壓的 JSONL。已完成批次可攜帶 `manifest.json` 和整個 `archive/` 獨立重播。運行中備份須使用一致的檔案系統快照。

單次執行或 cron 可呼叫 `python3 01_collector/01_collect.py merge-once --input "$DATA_ROOT/binance" --buffer-seconds 300`。鎖僅協調同角色的程序，worker 收訊或 02 讀取歸檔時皆可與合併並行。若其中一路突然失聯，另一席持續封段，合併器等待缺席者恢復並公布進度，期間須預留暫存空間。同一台宿主機上的兩個容器仍共用電源、磁碟與網路，兩路同時離線期間的行情需要獨立採集主機或可回補的上游來源。

完整結束某家批次時先停止兩個 worker 及該家的常駐合併器。等最後封段通過同一緩衝期，再執行一次收尾。可輪流重啟個別 worker 並沿用同一 run，只有明確要求 `--finalize` 才會發布 `stopped`。

```bash
docker compose stop binance-a binance-b binance
# 等最後一段達到 BUFFER_SECONDS 後執行。
docker compose run --rm --no-deps binance merge-once --input /data --buffer-seconds "$BUFFER_SECONDS" --finalize
```

既有 schema v3 混合 JSONL 可用 `python3 01_collector/01_collect.py archive --input <交易所的舊run>` 原地轉存。此命令會在驗證後回收對應的舊混合檔。要保留原有檔案布局，可在整個已停止批次的副本上執行。舊 supervisor 的即時 worker ACK 仍屬該模式的交付機制，固定 worker 的封段收據由上述新部署提供。

## 舊 supervisor 部署的啟動與交接

從 Git 專案根目錄開啟 Bash，在同一個終端執行本頁命令。以下預設選擇全部五家。若只採集 OKX，可把陣列改成 `EXCHANGES=(okx)`。若採集兩家，可寫成 `EXCHANGES=(bybit upbit)`。商品與 channel 在建置前於設定檔中修改。[採集設定](settings.json)

```bash
cd tardis_sample/step2
EXCHANGES=(binance bybit okx coinbase upbit)
DATA_ROOT=$(python3 01_collector/01_collect.py new-run)
export DATA_ROOT
RUN_ID="${DATA_ROOT##*/}"
docker compose -f 01_collector/deploy/supervisor/compose.yaml config --quiet
docker compose -f 01_collector/deploy/supervisor/compose.yaml --profile build build collector
```

`collector` 是建置五家共用映像 `market-collector:local` 的目標，每個交易所服務以 `--exchange` 載入自己的採集模組。`new-run` 會產生 UTC 時戳加隨機後綴的批次名稱並印出絕對路徑。只在開新批次時執行一次。

### 每家 30 秒的首次驗證

```bash
for exchange in "${EXCHANGES[@]}"; do
  docker compose -f 01_collector/deploy/supervisor/compose.yaml run --rm "$exchange" \
    python /app/step2/01_collector/01_collect.py cluster --exchange "$exchange" \
    --output /data --host-output "$DATA_ROOT/$exchange" --duration 30 || break
done
```

這個迴圈逐家執行。每家收訊 30 秒後會停止、排空並封存，再開始下一家。請在每家的 `$DATA_ROOT/<服務名稱>/` 查看 `manifest.json` 的 `status` 是否為 `stopped`、`raw_records` 是否大於零。原始分段位於 `raw/<UTC 接收日期>/`。另看 `status.json` 的 `missing_required_sources` 與 `uncovered_gaps`，確認短測中觀察到的來源缺失及序號缺口。排空後可匯出原生 CSV，或直接將此目錄交給 02。

### 正式收集時同時啟動所選交易所

準備開始長期收集時，沿用上方的交易所清單，另外指定正式批次。

```bash
DATA_ROOT=$(python3 01_collector/01_collect.py new-run)
export DATA_ROOT
RUN_ID="${DATA_ROOT##*/}"
docker compose -f 01_collector/deploy/supervisor/compose.yaml up -d "${EXCHANGES[@]}"
docker compose -f 01_collector/deploy/supervisor/compose.yaml ps "${EXCHANGES[@]}"
docker compose -f 01_collector/deploy/supervisor/compose.yaml logs --tail=30 "${EXCHANGES[@]}"
# 顯示 supervisor 動態建立的所有 worker，名稱含交易所、批次識別及 worker ID。
docker ps --filter label=collector.exchange --format '{{.Names}}'
```

到收集終點再執行停止命令。若另開終端，請先回到 `tardis_sample/step2` 並設回同一組 `EXCHANGES`、`RUN_ID` 和 `DATA_ROOT`。

```bash
docker compose -f 01_collector/deploy/supervisor/compose.yaml stop "${EXCHANGES[@]}"
```

也可只停止其中一家，例如 `docker compose -f 01_collector/deploy/supervisor/compose.yaml stop okx`。該家排空後即可處理其完整批次，其他服務可繼續採集。

直接在主機啟動 `cluster` 時，省略 `--output` 即會自動建立 `output/raw/<run_id>/<交易所>/`。可用 `--output-root` 指定新批次的上層，例如外接磁碟。終端會記錄選中的路徑。重啟既有批次或以 `--takeover` 交接時，將原批次路徑傳給 `--output`。

## 監控採集

在同一個 Bash 終端選擇要看的交易所。持久日誌為 `$DATA_ROOT/<交易所>/supervisor.log`，每五秒記錄健康狀態。`status.json` 提供目前的 worker、WS 群組交接原因、積壓及未解缺口。

```bash
EXCHANGE=binance
tail -F "$DATA_ROOT/$EXCHANGE/supervisor.log"
```

可用 `docker compose -f 01_collector/deploy/supervisor/compose.yaml logs -f "$EXCHANGE"` 查看 Compose 主管的終端日誌。主管升級交接、故障恢復、named volume 與第二顆磁碟的部署方式見 [Docker 部署指南](deploy/DOCKER_DEPLOYMENT.md)。

## 設定與涵蓋範圍

```json
{
  "exchanges": {
    "binance": {
      "markets": {
        "binance": {"symbols": ["BTCUSDT"], "channels": ["trade", "depth@100ms", "depthSnapshot", "bookTicker"]},
        "binance-futures": {"symbols": ["BTCUSDT"], "channels": ["trade", "depth@0ms", "depthSnapshot", "bookTicker", "ticker", "markPrice@1s", "openInterest", "forceOrder"]}
      }
    }
  }
}
```

這是完整 `01_collector/settings.json` 中的配置片段，其他連線、REST 與儲存設定仍保留。沒有 `exchanges` 的舊設定可以讀取；新版每個市場可以使用不同商品及 channel。

`01_collector/01_collect.py cluster` 在每個 worker 內，依市場、原生 WS channel 及路由分組。按商品訂閱的 channel 為 BTC、ETH 各開專線，其餘商品共用一條 WS。每組裝滿 `redundancy.group_size` 與交易所訂閱上限中較小的數量後，才開下一條。OKX 永續清算按整個 SWAP 市場推送，每個 worker 共用一條清算訂閱，原始資料只保存設定商品的成員。

例如預設 Binance 期貨 `bookTicker` 每個 worker 有三條 WS，分別訂閱 `BTCUSDT`、`ETHUSDT`、`GRTUSDT + SOLUSDT`。新增一般商品只需加入該市場的 `symbols`。以基礎資產判斷分組，例如 Upbit 的 `BTC-SOL` 屬於其餘商品。Binance、Bybit 若新增使用特殊報價幣的連寫商品，可在該市場明確指定 `"base_assets": {"BTCXYZ": "BTC"}`。同一基礎資產的不同報價交易對會進入同一資產組。

可用 `python 01_collector/01_collect.py cluster --exchange binance --dry-run` 檢查 `groups` 中每條 WS 的 ID 及完整商品名單。運行日誌中的 `connect_attempt` 會記錄相同 ID，例如 `binance-futures/bookTicker/others/0`。變更商品或來源設定後使用新 run 目錄。

| 交易所主管 | 市場 ID | 預設商品 | 每商品原生 channel 數 |
|---|---|---|---|
| binance | binance、binance-futures | BTC、ETH、SOL、GRT 的 USDT 商品 | 現貨 4、期貨 8 |
| bybit | bybit-spot、bybit | BTC、ETH、SOL 的 USDT 商品 | 現貨 3、linear 5 |
| okx | okex、okex-swap | BTC、ETH、SOL 的 USDT／USDT-SWAP 商品 | 現貨 3、swap 9 |
| coinbase | coinbase | BTC-USD、ETH-USD、SOL-USD | 3 |
| upbit | upbit | KRW-BTC、KRW-ETH、KRW-SOL | 2 |

Binance 預設每天為 48 個原生 channel CSV；五家合計 123 個，包含只有 header 的靜默來源。這與第 02 階段的 32 組 Binance Tardis CSV 是不同輸出。

採集目標依 [Step 1 報告第 1、3 節](../../step1/step1_report.md) 和 [八個市場的 exchange_info](../../../share_code/exchange_info/) 選定。01 保存下表的原生來源，02 才將原文轉成目標 CSV。市場與商品可在 [settings.json](settings.json) 調整。

| 市場 | `book_ticker` | `quotes` | `trades` | `liquidations` | `derivative_ticker` |
|---|---|---|---|---|---|
| Binance 現貨／期貨 | bookTicker | 現貨 depth@100ms、期貨 depth@0ms，均接 REST 千檔快照 | trade | 期貨 forceOrder | 期貨 ticker、markPrice@1s、openInterest（目標每商品約 6 秒） |
| Bybit 現貨／永續 | orderbook.1 | orderbook.50 | publicTrade | 永續 allLiquidation | 永續 tickers |
| OKX 現貨／永續 | bbo-tbt | books（100 ms） | trades-all（business 端點） | 永續 liquidation-orders | 永續 tickers、mark-price、funding-rate、open-interest、index-tickers |
| Coinbase 現貨 | ticker | level2_batch 的 snapshot／l2update | matches | — | — |
| Upbit 現貨 | 無原生來源 | orderbook | trade | — | — |

Coinbase 使用免驗證的公開 `level2_batch`，約每 50 ms 合批，與 Step 1 的即時 L2 覆蓋粒度有差異。OKX 以標的代碼訂閱指數，例如 `BTC-USDT-SWAP` 對應 `BTC-USDT`。舊 run 內的 OKX 聚合成交仍可重播，逐筆粒度及新增欄位自新版採集起取得。

## Supervisor 與 worker 如何維護

```text
同一交易所主管（不同市場保留自己的商品、channel 與輸出位置）
  ├─ Worker A 的 WS 群組 → 持久 spool ─┐
  └─ Worker B 的 WS 群組 → 持久 spool ─┴─ Unix socket → 去重 → JSONL fsync → ACK
          換線期間其中一個群組加開一條 WS                  └─ 封段 → 按需匯出 channel CSV
```

- 每家主管管理兩個相同 worker。例行排程每 600 秒在 A/B 之間輪流選一個群組，成功後再等 600 秒。先訂閱候選 WS，至少觀察新 session 10 秒，逐商品核對三條線已提交的共同事件。一般來源需三筆，稀少來源需一筆。通過才關舊 WS。
- 弱身分來源保留兩條線。達到 `ws_max_age`（預設 82,800 秒）會優先安排候選。未能驗證時撤回候選並記錄原因。若多組同時到期，依單一交接名額排隊。
- 控制通道證實一條線停滯、對側持續收到行情時，立即嘗試候選並與健康側核對。現役 session 若出現原生序號缺口或無效行情，也會優先嘗試該群組。實際網路斷線由該路自行重連。積壓時暫停例行換線，縮小索引整理批次；三個新鮮低水位心跳後恢復。
- worker 的待交付資料先進 SQLite WAL，只有持久批次才送出。supervisor 先交易保存去重決策／outbox／輸入游標，再寫入 JSONL 並 fsync，最後 ACK；確認後刪除 worker payload。崩潰邊界可截斷未提交尾端並重送。
- 主管失聯時現有 worker 繼續收訊、保存未確認資料、自行重連；不換代。主管恢復後接管同身分 worker。spool 有容量上限，滿載／磁碟錯誤停止並告警，不以丟掉最舊資料解決壅塞。
- 判斷收訊停滯時，主管要求整條分組連線持續停滯、另一條有至少三筆新增事件，且控制狀態新鮮。單個冷門商品靜默不觸發整組重連。新 session 預設觀察 15 秒，兩次修復間隔至少 60 秒；修復請求綁定舊 session、接收進度及五秒有效期。主動修復不降低已可用路由的評價。連線使用獨立 ping/pong；只有行情才能作為共同事件證據，ACK 或心跳不能替代。
- 跨路等待預設 5 秒，用於缺口／落後觀察。JSONL 按 supervisor 提交序號保存，不聲稱為交易所全局排序；遲到的新事件照樣保留。無歷史補數，較晚資料不會回溯改寫既有 quotes。

### 去重與歧義

以市場、商品、channel 隔離原生身分。Binance trade ID／book 更新序號、Bybit trade i／訂單簿事件、OKX tradeId／序號事件、Coinbase trade_id／ticker sequence、Upbit sequential_id 可辨識副本；重置、初始快照與增量另行區分。批次只逐個原生事件去重；部分重疊不刪除整批。拆分封裝帶 `batch_split_version=1`、`batch_index`、`batch_size`，原生事件欄位及外層必要資訊保留。

**沒有可靠原生身分的來源不強行去重。** 例如部分 ticker、清算及無序號快照，價量及時間相同仍可能是不同事件；會保留並標示 `identity_unverified=true`，日誌彙總 `ambiguity_preserved`。這些可能包含 A/B 副本，但不另存 A/B 資料集。相同強身分卻有不同內容時兩版都保留，標示 `content_conflict` 並阻止交接。不能把此策略宣稱為所有來源都已證明零重複或零缺失。

Binance depth 可核對 U/u 或 pu/u；OKX books 可核對 prevSeqId/seqId 及重置。其他來源只按 adapter 宣告觀察，不把 ID 遞增當成連續整數。已觀察的單路缺口由另一條序號鏈覆蓋時記錄 `single_path_gap_covered`；等待後仍未覆蓋記錄 `uncovered_sequence_gap`。兩路都換 session 仍保留合併序號監測。

新 run 的 `manifest.json` 記錄 `dedup_rule_version=2`。強身分事件比較完整原生封裝，批次只排除其他成員。Bybit 的同一成交若只有外層 `ts` 不同，01 保留兩份並記錄發布欄位差異，02 依成交時間、方向、價、量及 ID 去重。舊批次仍可離線重播。

正常逐筆收訊證據滾動保留 24 小時，以整數索引記錄副本與 session。到期後按 UTC 小時、來源及路徑彙總。交接、衝突、未解序號缺口與待交付範圍可延後整理。歷史查重持續使用完整身分及內容指紋。第二顆本機磁碟的掛載、健康指標和日誌指令見 [Docker 部署文件](deploy/DOCKER_DEPLOYMENT.md#監控群組換線及資料盤)。

## 原始批次目錄

```text
<exchange-run>/
  manifest.json              # 封裝版本 3、來源配置、映像／程式／設定雜湊
  supervisor.log             # 五秒心跳、雙路覆蓋、交付、缺口、換代及封段游標
  status.json                # 最新程序／傳輸／來源與提交狀態
  raw/YYYY-MM-DD/*.jsonl[.gz] # 該 UTC 接收日的原始分段，正在寫入的段為 .jsonl.part
  _state/                    # SQLite 去重索引、提交游標、排程及控制 socket
  _spool/<worker>/            # 未確認交付暫存；ACK 清理 payload，退出排空後刪除目錄
```

CSV 仍一個原始 channel 一個檔案，按**接收時間 UTC 日期**分檔；第 02 階段才按事件日期輸出 Tardis。JSONL 包含原始 `raw`、`local_timestamp`、`source_session`、`delivery_sequence` 等追溯資訊；`seq` 是主管提交序號。原文價格／數量不經 float 轉換。

## 隔天取出前一天的資料

01 以 worker 的 `local_timestamp`（UTC 接收時間）決定日期。UTC 00:00 對應上海時間 08:00。即使同一個提交批次跨午夜，每個 JSONL 分段也只屬於一個日期。worker 稍後補交的舊行情會進入原接收日的目錄。每日目錄保留短分段，讓封存、冷盤搬移及故障恢復能逐段進行。整批重播依檔名中的首筆 `seq` 排序。

從 `tardis_sample/step2` 執行以下指令。將 `RUN_ID` 換成正在採集的批次；可用 `binance`、`bybit`、`okx`、`coinbase` 或 `upbit` 作為 `EXCHANGE`。

```bash
RUN_ID=run-001
EXCHANGE=binance
DAY=$(python3 -c 'from datetime import datetime, timedelta, timezone; print(datetime.now(timezone.utc).date() - timedelta(days=1))')
RAW="01_collector/output/raw/$RUN_ID/$EXCHANGE"

# 需要攜帶整天原文時，匯出一個 <DAY>.jsonl.gz。
python3 01_collector/01_collect.py export-jsonl --input "$RAW" --date "$DAY" \
  --output "01_collector/output/daily-jsonl/$RUN_ID/$EXCHANGE"

# 每個市場、商品、原生 channel 在這一天各有一個 CSV.gz。
python3 01_collector/01_collect.py export-csv --input "$RAW" --date "$DAY" \
  --output "01_collector/output/channels/$RUN_ID/$EXCHANGE"
```

兩個命令都可在 supervisor 繼續採集時執行。`export-jsonl` 逐行保留原文，回報 `sealed_through_seq` 和筆數。目的地已有同名檔時會拒絕覆寫；若有遲交且要取得更新的整日版本，可指定新的匯出目錄。`export-csv` 則可對同一目錄重跑，補上已封存的新列；同一批次的逐日和全量匯出可共用該目錄。回報中的 `rows` 為該目錄累計匯出的資料列數。若目標日期的尾段仍在寫入，請在下一次封段後重試。第 02 階段直接使用原始批次根目錄進行跨日預熱。[02 每日正規化](../02_normalize_tardis/README.md#採集期間處理前一天)

## 匯出原生 channel CSV

沿用要匯出的那一批 `RUN_ID` 和 `DATA_ROOT`。以下每次掛載一家交易所的輸入，並將各家的匯出游標分開保存。採集中可匯出已封存的 JSONL，排空後再執行同一命令即可補齊尾段。

```bash
mkdir -p "$PWD/01_collector/output/channels/$RUN_ID"
for exchange in "${EXCHANGES[@]}"; do
  docker run --rm --network none \
    --mount "type=bind,source=$DATA_ROOT/$exchange,target=/input,readonly" \
    --mount "type=bind,source=$PWD/01_collector/output/channels/$RUN_ID,target=/output" \
    market-collector:local python /app/step2/01_collector/01_collect.py export-csv \
    --input /input --output "/output/$exchange" || break
done
```

輸出依交易所、市場、商品、接收時間的 UTC 日期及原生 channel 存放。例如 OKX 現貨成交位於 `01_collector/output/channels/<RUN_ID>/okx/okex/BTC-USDT/<日期>/trades.csv.gz`，Upbit 則是 `upbit/upbit/KRW-BTC/<日期>/trade.csv.gz`。直接使用主機 Python 時，可執行同一入口，例如 `python3 01_collector/01_collect.py export-csv --input "$DATA_ROOT/bybit" --output "$PWD/01_collector/output/channels/$RUN_ID/bybit"`。[Python 依賴](../requirements.txt)

輸出位於 `<output>/<market>/<symbol>/<接收 UTC 日期>/<channel>.csv.gz`。每次只讀開始時已封存的 JSONL，採集中與停止後均可執行；當前的 `.part` 留到下次。資料直接寫為 gzip，連今天的檔案也不必保留未壓縮副本。跨日遲到只在舊日期檔追加新的 gzip 成員，解壓後沿用原表頭與提交順序。首次遇到新日期會補齊靜默來源表頭。

`export.sqlite` 在指定輸出目錄中保存來源身分、提交序號與壓縮檔位元組偏移。每批最多 8 MiB 原始資料或 8,192 筆；單筆大型訊息完整處理。只同步有變更的檔案，完成後才更新游標。遇到中斷時對同一目錄重跑即可；工具會先撤回未提交的尾端。每個目的地只允許一個匯出程序。讀取 CSV 請等命令成功結束，並使用支援多成員 gzip 的讀取器，例如 Python 的 `gzip.open`。第一次使用請指定空目錄，舊的 `channels/` 保留。完整重建時另外指定新的輸出目錄。停止批次的唯讀備份只需 manifest 與完整封存 JSONL 即可匯出；接續採集仍需要完整狀態。

使用 Docker named volume 時，將輸入掛載改為 `--mount "type=volume,source=$COLLECTOR_VOLUME,target=/input,readonly"`，逐家指定該批次的 volume。若有分段已移到冷盤，另外唯讀掛載原冷盤並設定容器內的 `COLD_ROOT`。[冷盤掛載與重播](deploy/DOCKER_DEPLOYMENT.md#選用第二顆本機磁碟)

## 重播及歷史批次

要從已停止採集的批次重建原生 channel CSV，請指定新的輸出目錄。若需每日對帳，可用外部排程在 UTC 00:05 匯出前一天已封存的分段。

```bash
python 01_collector/01_collect.py replay --input 01_collector/output/raw/run-001/binance \
  --output 01_collector/output/channels/replay-001
```

不正常結束先用相同版本啟動主管恢復；純離線恢復可用 `--recover`，只讀已提交偏移以內的完整資料。第 1 版 raw、第 2 版 gzip raw 讀取仍保留。`run`／`supervise` 是舊單程序相容命令，不具備雙副本整合；新部署使用 `cluster`。無 Docker 時可用 `cluster --backend local --duration 30` 作同入口的短測。

舊路徑 `output/01_raw/`、`output/01_channels/` 分別對應 `01_collector/output/raw/`、`01_collector/output/channels/`。外部腳本與 systemd 設定請使用新入口。搬移歷史批次後，將實際 run 路徑傳給 `--input`。歷史 manifest、日誌和報告保留採集時的路徑。

## 容量與運行日誌

`ws_coverage` 按市場、商品、WS channel 記錄目前兩名現役 worker 的 session。第一次收到資料、兩路皆收到資料與主管首次觀察到共同事件分別記為 `first_receive_us`、`both_receive_us`、`matched_observed_us`。共同事件依原生身分及已提交的雙路觀察辨識，普通來源需三筆、稀少清算一筆。缺少強身分時顯示 `observed_only`，換線後重新累積。共同事件是心跳抽樣證據，嚴格交接仍會另外查核。

每五秒 `[datetime] LEVEL ...` 日誌包含 worker 程序與 IPC、收訊來源數、入列／持久化／ACK 序號、spool bytes、最舊待交付年齡、記憶體佇列大小、ACK 往返時間、索引／落盤批次耗時、JSONL 提交與可供匯出的封段游標。最舊待交付超過十秒會告警。健康與資料使用獨立 IPC，資料 ACK 等待不會遮蔽收訊狀態；同步配額操作在背景執行緒序列化。`status.json` 保留逐來源時間。`observed_not_proven_complete` 表示可觀察的運行情況，並不是完整性證書。

兩個 worker 共用 REST 租約與配額，換線時沿用同一份排程。Binance 以 exchangeInfo 與回應權重核對，保留設定較小的上限；檢查 REQUEST_WEIGHT、RAW_REQUESTS 的已公布視窗，處理 429／418、Retry-After 與冷卻。例行最多 70%，初始化／缺口快照 20%，剩下 10% 餘裕。OI 與快照分開公平派送，不重疊追趕。

Binance 預設 `snapshot_interval: null`。首次收到該商品的深度更新後取一次快照，合併來源出現未覆蓋的序號缺口時再補取。明確填寫秒數可啟用原有的週期快照。以 501 個期貨商品、每分鐘 1200 權重計，初始化快照每分鐘最多 12 個，約需 42 個配額視窗。若明確設定每 300 秒刷新，例行預算分配會把有效 OI 週期調至 60 秒、快照調至 1800 秒。`source_warmup` 逐市場及來源記錄剩餘商品數與預估視窗。

配額只協調**這組部署**的副本。相同出口 IP 上其他程式或另一套採集部署也會消耗配額，須共同分配設定上限；回應 header 可反映部分外部用量。Docker 並不能把 IP 限額變成每個容器各一份。

依交易所各自限制分組及限制每秒連線嘗試，參考：[Bybit 連線規則](https://bybit-exchange.github.io/docs/v5/ws/connect)、[OKX 文件](https://www.okx.com/docs-v5/en/)、[Coinbase 連線規則](https://help.coinbase.com/en/exchange/managing-my-account/market-data-connections)、[Upbit 規則](https://docs.upbit.com/kr/reference/rate-limits)。OKX 優先使用現行 443 路由。Binance 不把 trade 換成 aggTrade，也不把 depth@0ms 換成 100ms；來源缺失如實記錄。

所有容器仍在同一主機。主機、共同網路、磁碟或交易所本身的資料限制可能同時影響 A/B；沒有跨主機容錯及歷史補數。每路 spool 預設上限 2 GiB，記憶體排隊上限 64 MiB；應以實際流量、磁碟速度與希望覆蓋的主管故障時間設定容量。

## 程式分工與測試

從 [01_collect.py](01_collect.py) 的 `main()` 開始。Docker 使用 `cluster` 啟動主管，再由主管使用同一入口的 `worker` 子命令啟動兩個副本。下面的路徑都相對於 `01_collector/`。

| 目錄 | 檔案與職責 |
|---|---|
| 根目錄 | `01_collect.py` 提供 CLI，`settings.json` 定義預設市場、商品與原生來源。 |
| [collectors/](collectors/) | 每家交易所一個 adapter，定義商品、訂閱、心跳、批次成員與事件身分。OKX 的文字心跳在 `okx.py`，Binance 的 REST 成本及原生 CSV 欄位在 `binance.py`。 |
| [runtime/](runtime/) | `supervisor.py` 管理副本與提交，`worker.py` 收訊與重送，`leadership.py` 處理主管換版，`redundancy.py` 管理來源分組與版本身分。 |
| [runtime/network/](runtime/network/) | `transport.py` 選擇 adapter 並提供傳輸工具，`rest_schedule.py` 管理共用配額與租約，`ws_rotation.py` 處理 WS 換線。只有訂閱包含 REST 來源的 worker 會啟動 REST 輪詢。 |
| [runtime/replicas/](runtime/replicas/) | `replica_protocol.py` 拆分及辨認事件，`evidence.py` 保存各 session 的收訊證據，`replica_monitor.py` 判斷覆蓋、缺口與交接條件。 |
| [storage/](storage/) | `delivery.py` 包含 worker 的 Spool 與主管的 MergeStore。`receipts.py` 維護連續 ACK，`pending_ranges.py` 記錄待交付範圍。`raw.py` 提供直接採集寫入器及原始匯出，`channel_export.py` 提供增量 CSV 匯出。 |
| [storage/archive/](storage/archive/) | `retention.py` 壓縮封段、整理索引，`cold.py` 驗證冷盤複本及查詢歷史索引，`storage_health.py` 監控資料盤。 |
| [deploy/](deploy/) | `Dockerfile`、兩份 Compose 配置與部署指南。`container_runtime.py` 建立或接管 worker，`systemd/` 提供服務範例。 |
| [ops/](ops/) | `recover_spool_copy.py` 在獨立快照副本內恢復已落盤的 worker 資料。 |
| [../common/](../common/) | Step 2 共用的原始紀錄讀取、JSON 解碼、市場對應與各交易所訊息分類。 |

追一筆 WebSocket 行情時，先讀 worker 的 `message()` 和 `Spool.emit()`，再從 `send_connected()` 越過 Unix socket，接到主管的 `accept()`、`commit_batch()` 和 `MergeStore.ingest()`。正式 JSONL 由 `write_segment()` 同步到磁碟，之後主管才回覆 ACK。[收訊](runtime/worker.py) · [主管接收](runtime/supervisor.py) · [交付與寫入](storage/delivery.py)

從 `tardis_sample/step2/` 執行回歸測試。

```bash
python3 -m unittest discover -s tests -v
```

固定測試涵蓋五家 ACK／心跳／原生身分、批次部分重疊、序號重置、雙路缺口、ACK 遺失重送、主管恢復、磁碟與容量故障、CSV 重播及 501 商品配額。每個自行維護函式最多 50 行，函式開頭與關鍵行使用繁體中文註解，亦有風格測試。

收訊時限只計算採集時間。高流量批次還需要時間排空並匯出 CSV。

## 2026-11-26 短測與儲存驗收

五家同時使用正式群組與完整商品設定，各採集 30 秒並排空。Binance 15,683 筆、Bybit 8,067 筆、OKX 3,837 筆、Coinbase 2,985 筆、Upbit 692 筆。Binance 現貨 GRT 的 `bookTicker` 和 `trade` 在這個視窗缺少事件，該批次標為 `incomplete`。123 個原生 channel CSV 分別匯出兩次，壓縮檔位元組一致，五家的 02 離線重播均完成。

同一組 8,192 筆固定成交由 A/B 分別提交，每批 256 筆，與 Git `7994399dcb37` 交替各跑三輪。以 SQLite `dbstat` 計算觀察表、路徑字典及相關索引，共從 2,064,384 降到 1,314,816 位元組（36.3%）。從 supervisor 接收批次到可回 ACK 的 P95，三輪中位數由 13.0 增為 16.6 毫秒。這次短測同時觀察到節省空間與提交延遲增加。24 小時邊界由固定時間測試覆蓋，跨裝置測試使用 Docker 中分別掛載的兩個檔案系統。

## 2026-11-24 歷史驗收與調整

目前的群組交接須通過驗證才能停止舊 WS。同身分的不同原文保留並記錄差異類別。`conflict_category` 區分 Binance spot depth 的發布時間差、Coinbase ticker 的滾動統計差與其他原生內容差異；分類不改變去重身分，也不放寬嚴格交接。無可靠身分的來源仍可能含副本，不宣稱已取得理想單路或證明零缺失。

主管獨立將封存 JSONL 以 gzip 無損壓縮；驗證解壓 SHA-256、同步檔案與目錄，再移除未壓縮副本。壓縮中斷保留原檔，離線 reader 不會重複讀兩個副本。第三版仍保留原始接收時間、行順序與 payload；第 02／03 階段介面不變。

`redundancy.index_hot_seconds` 預設 86400，已提交且最近一天沒有新觀察的索引搬到 `_state/index_archive.sqlite`。歷史身分及序號邊仍查詢得到，遲到事件不因 TTL 被漏判。新 run 的 `seen` 表將來源存為字典編號、可逆十六進位鍵存為二進位。其他原生字串保留原格式，熱區與歷史區共用永久字典。既有 run 使用原版本接續採集，不必就地遷移舊索引。封存分批以集合 SQL 處理，`index_archive_batch` 記錄包含等待提交鎖的耗時與每秒搬移筆數。每輪先持久複製、再刪熱索引，跨步驟崩潰可重做；不刪任何正式行情。`archive_batch_size=4096`、`archive_seconds=1` 限制每次工作量。歷史索引與正式行情仍隨保存期間增長；本次沒有設定資料保留期限或自動刪除歷史資料。磁碟需要按實際流量配置，封存速度不足也需調整批次與硬體容量。

部署新程式前先建置映像。若變更 worker、儲存或採集設定，使用新 run。相容的主管版本可沿用同一批次交接，操作方式見 [Docker 部署指南](deploy/DOCKER_DEPLOYMENT.md#讓兩個版本的主管交接)。既有資料可離線重播。實際 500+ 商品吞吐與 Ubuntu 主機的長期容量仍需另做壓測。

效能調整仍保留 SQLite `synchronous=FULL`：WAL 自動 checkpoint 門檻改為 16384 頁（通常約 64 MiB），每個 SQLite 連線的頁面快取目標為 64 MiB，減少索引頁反覆寫入；快取按需使用，部署需計入全部連線的記憶體容量。每批最多 2048 筆／16 MiB，worker 每 0.25 秒刷出持久批次；ACK 僅計算已確認前綴的位元組，不掃描整個積壓。WAL 與歷史索引仍需磁碟預算，不能以關閉同步換取速度。暫時 TCP／TLS 失敗採 worker 自己的短期退避，不再全域封鎖另一條健康路由；確定的來源探測／路由協議失敗才更新共用診斷。退役 worker 的完整健康快照及連線標記會清理，交付游標與合併序號仍保留。

停止時 `status.json` 與 manifest 明確列出 `missing_required_sources`。必要來源缺失標為 `incomplete`；正常退出只代表程序已排空結束，不等於行情驗收通過。

當時 86 項測試通過。隔離 Docker 原文重播使用相同 A/B worker、35 秒收訊時限，連同排空及 CSV 匯出約 45.3 秒完成：保存 94,922 列、必要來源齊全、四個清算來源無事件。來源中 94,319 個有可靠身分的 WS 事件版本全部保留；48 個 CSV 重新由 JSONL 生成後逐位元組一致，未確認交付與 outbox 均排空。無可靠身分的 572 筆仍保留，品質維持 `observed_not_proven_complete`，不是零缺失證明。

當時的 volume 配置的首次 supervisor 觀察延遲 P95 約 4.32 秒，日誌採樣最舊待交付最高 3.98 秒；此指標不含最後 fsync。較早 bind mount 短測最高待交付約 27.62 秒，但兩次也有 SQLite 快取設定差異，不能把改善全部歸因於 volume。同原文的提交核心基準從約 15.00 秒降至 11.65 秒，輸出摘要相同；這不是全管線或正式主機的容量保證。

當日五家各約 30 秒的連線嘗試皆遇到 TLS EOF 或連線重設，批次均標為 `incomplete`。
