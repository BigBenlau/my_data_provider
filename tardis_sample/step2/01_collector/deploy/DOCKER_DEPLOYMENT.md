# 固定 A/B 採集部署

主機需要 Bash、Python 3.10+、Docker Engine、Compose v2 和 cron。下列指令從 server 的 Step2 目錄執行。採集資料在專案相對路徑 `01_collector/output/raw/`。日常採集共十個 worker 和五個固定合併器，採集與合併使用獨立專案，Binance 獨立起算後另有自己的合併專案。

批次指標與交接紀錄中的路徑相對於各自 JSON 所在目錄。例如 `.rotation.json` 的 `new` 是批次目錄名，`release.json` 的 `merged` 通常是 `../merged`。設定指紋使用 `exchange_info/<市場>.json` 和來源內容摘要。Compose 主機掛載以 `01_collector/deploy/compose.yaml` 所在目錄為基準。容器內掛載點由 Docker 指定。以下 cron 範例從執行帳號的家目錄起算。

SQLite 工作庫要放在同一台 Linux 主機上、支援多程序檔案鎖和共享記憶體的本地檔案系統。不要將 `_state`、`_spool` 或共用配額目錄放在網路磁碟或跨虛擬機的分享目錄。macOS Docker Desktop 的 `fakeowner` 掛載測試曾出現索引不一致，改交易日誌模式也無法確保多寫入者安全。正式部署使用 Linux 原生磁碟。

若候選席啟動失敗，控制器只在取得該席獨占鎖並確認尚無輸入時發布 `unstarted` 空水位。此水位不能作為交付收據。任何待封段、未確認 spool 和已有交付均保留。更換寫入者失敗時回復原映像，確認其健康後再重試，連續失敗的等候期最長 30 分鐘。

## 日常更新與交接版本

使用已含 `deploy/controller.py` 的版本時，原有每分鐘的 `rotate` 排程可繼續使用。第一家到期、01 程式更新或明確指定新設定時啟動一輪，到五家全部完成並發布新 `.active-run.json` 為止。已經開始的輪次固定使用同一份部署程式和同一個映像 ID。目前沒有交接時，下一次 cron 通常在 60 秒內開始建置。交接中再次更新則先完成已固定的版本。每日只更換各家的 cohort 和兩個 worker，沿用採集 run_id 及長期合併器。採集程式或生效設定改變才另建 run_id。所有版本沿用歸檔身分及 seq。

01 Python 執行程式、共用依賴、交易所規格、Dockerfile、.dockerignore 或 Compose 變更會觸發更新。單獨改 02、03、測試、文件或 settings.json 不會自動更換採集版本。新版本會從每家實際啟動時間重算 24 小時。

| 時機 | 主機和 Docker 的動作 |
|---|---|
| `collecting` | 繼續採集。正常輪換以各家 manifest 的 `started_us` 加 24 小時計算到期時間。 |
| 程式指紋變更、第一家到期或明確執行 `rotate --from` | 保存部署程式、Compose、Dockerfile、規格及建置來源，核對後寫入 `.rotation.json`。五家現役採集指紋都符合新版本且合併器共用同一映像時沿用該映像，否則為新專案建置。 |
| `queued`、`overlap`、`buffer` | 每分鐘在同一把啟動鎖內驗證保存目錄的 SHA-256，使用獨立 Python 程序載入該輪程式與 Compose。建置曾中斷也以該版續跑。仍須通過舊容器、封段、收據、健康和身分檢查。 |
| 五家全部 `complete` | 更新 active 指標、移除交接日誌。下一輪開始時才選用更新後的部署程式。 |

在 server 的 `tardis_sample/step2`、已追蹤 `origin/main` 的 `main` 分支，以原採集帳號執行以下命令。部署程式已固定後，即使正在交接也能更新。仍建議與 cron 共用鎖，避免 Git 改寫檔案時恰好讀到一半的新入口。

```bash
flock 01_collector/output/raw/.launch.lock git pull --ff-only origin main
git log -1 --oneline
sudo journalctl -t step2-rotate -n 3 -o cat --no-pager
```

若希望拉取後立即推進一次，可直接用下列一行。首輪由主機建立一次新映像，逐家起動雙席再更新該家原有合併器，正常情況不需停止 cron 或 Docker。

```bash
flock 01_collector/output/raw/.launch.lock git pull --ff-only origin main && python3 -B 01_collector/01_collect.py rotate
```

若仍使用舊入口且曾暫時切到 detached HEAD，最保守的首次更新方式是等本輪完成。確認 `.rotation.json` 已移除且 `.active-run.json` 的 `path` 指向預期的新批次。再以相同的鎖執行 `git switch main` 和上面的更新命令。若正式更新已包含本功能，尚在交接的 `8e7bdfb`、`59a143c` 也能從本機 Git 物件補存原程式。首次補存會核對原採集指紋、候選批次、專案及已有映像，之後續跑無需 Git。無法核對的版本會停止推進，請恢復原始版本或保存目錄。

交接日誌的 `controller` 記錄格式版本、採集指紋 `code` 與目錄摘要 `sha256`。重疊升級另取 `upgrade.controller`。候選批次的 `release.json` 保存相同收據。部署程式保存在 `01_collector/output/.rotate-versions/<sha256>/`，內容相同的輪次共用目錄。此目錄不掛入採集容器，需由原部署帳號持有，禁止群組或其他帳號寫入。搬遷進行中的交接時，連同 `raw` 和該版本目錄一起保留。驗證失敗時不要手改指紋、刪除 journal、重建容器或執行首次升級命令。

以下唯讀查詢適用於日常輪換。交接中可看到各家階段及本輪映像。交接完成後按現役各家 manifest 中的開始時間估計下輪到期時間，適用於預設的 24 小時排程。程式更新可早於此時間交接。

```bash
python3 - <<'PY'
from datetime import datetime, timezone, timedelta
import json
from pathlib import Path

raw = Path("01_collector/output/raw")
journal = raw/".rotation.json"
if journal.exists():
    job = json.loads(journal.read_text())
    target = job.get("upgrade") or job
    print("交接中", job.get("target") or job["new"], target.get("image"))
    print("已保存版本", target.get("controller"))
    for name, record in target["families"].items():
        print(name, record["phase"], record.get("waiting", []))
else:
    active = raw/json.loads((raw/".active-run.json").read_text())["path"]
    print("現役批次", active.name)
    for name in ("binance", "bybit", "okx", "coinbase", "upbit"):
        start = json.loads((active/name/"manifest.json").read_text())["started_us"]
        due = datetime.fromtimestamp(start / 1e6 + 86400, timezone(timedelta(hours=8)))
        print(name, due.isoformat(timespec="seconds"))
PY
```

日常輪換仍沿用上一批的 `settings.json`。若要套用新的訂閱，待交接完成後再用 `rotate --from <當前批次>` 啟動下一輪，並確認包含既有來源。強制換批會立即啟動，無需等滿 24 小時。

## 已在 feb37f9 或 c49c441 執行重疊升級

如果 `.rotation.json` 已登記 `upgrade`、目標批次和映像，請用原部署帳號在 `tardis_sample/step2` 更新。以下命令與 `rotate` 共用啟動鎖。更新期間如有一輪 cron 遇到鎖，下分鐘會再檢查。保留現有 cron、容器和交接檔案。

```bash
flock 01_collector/output/raw/.launch.lock git pull --ff-only origin main
git log -1 --oneline
python3 01_collector/01_collect.py status
sudo journalctl -t step2-rotate -n 3 -o cat --no-pager
```

主機會從本機 Git 物件取回固定的 `ca487b9` 相容控制器，核對原目標、映像和五家已登記的版本身分。淺層 checkout 必須先補齊該版本。可接續已核對的 `feb37f9` 和 `c49c441` 交接，若程式、設定、專案或映像核對失敗，先查明差異。無須重建映像、重跑 `--upgrade-overlap` 或重啟採集。此交接完成後，下一次 cron 會按當前程式版本選擇或建置映像。

Binance 在 `switching` 時已完成舊寫入者的停止步驟，固定入口可能仍指向舊歸檔。確認日誌中 Binance 進入 `complete` 且 `errors` 為空，再看下一家。若仍在等待，依 `waiting` 所列的席位、來源或驗證項目追查。單次狀態表的 `Down=0` 只反映取樣當下。

### 第一代已停收，正式歸檔仍在等待 legacy

Bybit、OKX、Coinbase、Upbit 分開顯示第一代的 `legacy_phase` 和新版的 `phase`。先讓進行中的人工結案命令結束，再更新主機程式。下一輪 cron 會辨認已有效結案的批次。不要修改 manifest、水位或交接紀錄。

| 第一代進度 | 主機行為 |
|---|---|
| `buffer` | 核對舊容器、掛載、原批次與歸檔引用。兩席均已停止且封尾正確，等兩份封尾和原訂緩衝都滿 300 秒後，只停止該家第一代合併器，沿用其映像和執行身分離線結案。即使新版合併器不健康，這一步也能執行。 |
| `finalized` | 舊 manifest 的 `status=stopped`、`run_id`、`raw_records` 與成功歸檔報告的 `verified_through_seq` 已核對。日誌的 `legacy_finalized_seq` 為舊批末端。正式合併器讀完舊批後可繼續處理積壓。 |
| `complete` | 新版接手檢查已通過，正式歸檔的 `_state/predecessor-complete.json` 核對舊批身分與末端，第一代工作庫回收收據已確認。第二代停收仍受新版健康和交付檢查保護。 |

看到 `worker_merge_complete` 或 `supervisor_health` 只能確認當輪合併結果。若仍是 `phase=overlap`，檢查 `waiting`、`errors` 及 `status --exchange bybit --json` 的歸檔進度。第一代既有末端與新版正式序號各自計數，無須相等。已在緩衝的其他交易所也可自行結案，新版 A/B 仍逐家啟動。

## 已有兩代同時採集

以下流程適用於原批 `20261202T181636Z-0192151e` 與中間批 `20261207T142859Z-0f22f63b` 仍由同一份 `.rotation.json` 交接的主機。程式讀取登記的批次及容器，不依名稱猜測。**保留兩代收集中的容器及資料**。進行版本更新時只暫停舊的輪換排程，以免 Git 切換途中由舊程式推進交接。不要執行 `start`、`--retry-empty`、`compose down` 或手動移除 SQLite、WAL、封段。

### 1. 更新並預覽

以 `mc05427` 從 server 的 `tardis_sample/step2` 執行。預覽只查核目前掛載、容器身分、排程可寫性、歸檔及訂閱。沒有新建目錄、資料庫或容器。尚未正式登記時，預覽的候選批次名稱僅供參考。

```bash
(
  set -eu
  test "$(id -u):$(id -g)" = 1001:1001
  git pull --ff-only origin main
  git log -1 --oneline
  docker compose version
  df -h 01_collector/output/raw
  python3 01_collector/01_collect.py plan
  python3 01_collector/01_collect.py rotate --upgrade-overlap --fresh-archive binance --dry-run
)
```

核對 `status=preview`、`old`、`current`、`fresh_archive=binance` 及五個交易所。必須是原交接仍存在、Binance 仍在 overlap、原來的中間批與共享 `/quota` 掛載符合登記的情況。若檢查失敗，保留現場，先解決錯誤列出的掛載、權限或版本問題。已完成首次升級時會回報 `complete`。

### 2. 啟動一次並定期推進

```bash
python3 01_collector/01_collect.py rotate --upgrade-overlap --fresh-archive binance
python3 01_collector/01_collect.py status
```

第一次執行會保存 `target`、設定、程式指紋和建置的映像 ID。此後以同一使用者在 `crontab -e` 放入[定期輪換](#定期輪換與磁碟回收)的單一 `rotate` 排程。**每次指令只推進一輪**，沒有 cron 時手動執行 `python3 01_collector/01_collect.py rotate` 可接續。監察命令只查詢，無法代替輪換排程。

- Binance 先在 `fresh-<target>/binance` 建立獨立合併器、歸檔 ID 及從 1 起的正式序號。第一筆正式原文的接收時間決定起點。共用舊出口資料庫，另行登記新歸檔的快照任務。新側以同一把持久租約接手 OI，保留原有間距。只認可新歸檔的 8 份深度快照、相應更新邊、4 路 OI，以及新 A/B 各自已驗證的輸入。兩席各自本次程序的第一筆行情也須通過歸檔驗證。達標且兩席已實際收訊至少十分鐘，才分別停止原批和中間批 Binance。兩代舊席停妥及封尾後，以同檔案系統的原子交換切換 `merged/binance`。舊固定入口移到 `preserved-<target>/binance`，原批維持原位，保留既有引用、工作庫和待驗證段。**不補舊積壓，也不回收舊 Binance 工作庫。**
- Bybit、OKX、Coinbase、Upbit 延續正式 `run_id` 和 `seq`。可完成的上一輪先交接。需要新候選時，同時啟動該家 A/B，沿用原合併專案更新唯一寫入者。Coinbase 先預留每商品的訂閱容量，重複 heartbeat 過多時等待第一代安全退出。舊批僅在完成緩衝、排空及驗證後回收，歷史 `manifest.json`、`archive/` 和共用排程保留。
- 新部署使用當前非 root 帳號寫檔。第一代既有目錄的離線封尾和驗證回收沿用原容器的檔案身分。不要更動正在使用的共用排程所有權。升級依交易所逐家進行，若前一家尚未完成，後面仍在舊部署繼續採集。舊兩代尚在運行時總數會高於平日 15 個。
- 全部交接成功後，`<target>/upgrade-receipts.json` 留下各家的容器身分、映像、歸檔及交付收據，切換 `.active-run.json` 後移除交接紀錄。之後正常每日輪換使用同一組固定合併器。

### 3. 監察及中斷恢復

```bash
python3 01_collector/01_collect.py status --watch 10
python3 01_collector/01_collect.py status --exchange binance --json | python3 -m json.tool
journalctl -t step2-rotate -n 20
```

按 Ctrl+C 結束觀察。交接中，`status` 優先報告已掛入的候選。02 在切換前仍讀原固定入口。首份封段約需一分鐘，之後有 300 秒緩衝，另加合併及核驗時間。初期的等待收據可正常出現。

交接時，`rotate` 逐一核對同一批 A/B 的市場、商品及原生 WS 頻道。兩席各自須有近期心跳、正確封段和最近 60 秒內的 WS 行情寫盤進度。剛封段而心跳落後時最多等一個心跳週期再讀一次。兩席都要通過容器健康檢查，重疊時間、歸檔收據、REST 和 Binance 快照接合仍需分別通過。

- 某一路有一席有效且另一席可證明異常未滿 60 秒，允許交接。持續時間不明或達到 60 秒均等待。
- 同一路兩席都失效時立即阻止交接。上一輪健康、試線、其他商品或 REST 的寫入都不能代替該路行情。
- 深度及一檔等定期來源不能以雙邊安靜通過。非定期來源雙邊安靜時，兩席都要有當前連線的實際落盤紀錄與近期活動。稀疏清算另按有效訂閱和近期控制活動核對。
- 僅 GRT 原生成交允許新 A/B 均無首筆時交接。四席連線、訂閱與近期活動持續有效，舊席沒有新成交，新席另有近期實際寫盤。用同出口配額在首尾至少 600 秒查兩次最近公開成交，ID 及時間均相同且早於新批才可採信，末次查證限 30 秒。Upbit 另查 LIST_SUBSCRIPTIONS。失敗時繼續等待，診斷回應不進正式行情。
- 深度發現未確認的共同缺口時，須先取得有效的恢復證據。Binance 快照及更新鏈的狀態可查 `status --json` 內的 `snapshots` 及 `workers.A.depth`、`workers.B.depth`。
- 整席故障重啟沿用獨立檢查，要求留下的單席能覆蓋必要來源。

| 看到的情況 | 可執行的恢復步驟 |
|---|---|
| 建置或啟動中斷，`launching` 未完成 | 排除 Docker 或磁碟問題，保留該輪部署目錄並使用原 UID，再執行 `rotate`。程式沿用同一批次、專案和已建置映像。 |
| 更新合併器失敗 | 啟動失敗或重疊階段連續觀察異常達 180 秒，按已登記的舊映像回復該家的唯一寫入者。保留舊席和待驗證封段，冷卻後自動重試。核對 journal 中 restoring、retry_at 和 waiting，勿另起合併器。 |
| `overlap` 持續等待 | 查看 `waiting`、`status --json`、新舊兩側心跳、實際封段及已驗證輸入。等待配額、WS 恢復或 REST 收據。缺口快照無法接合時只重排該商品。不要手動停舊席。 |
| `switching` 遇到鎖佔用 | 讓既有 02 重播結束，下輪接續。若交換已生效而尚未改回舊批連結，重試會核對新舊身分並完成連結。不要手動移動這些目錄。 |
| `buffer` 長時間不前進 | 核對舊席 `sealed.json`、歸檔錯誤、待驗證封段及舊前綴完成收據。驗證失敗時原檔保留，排除根因再執行 `rotate`。 |
| 身分、路徑、程式雜湊或映像不符 | 中止自動推進，核對登記的完整容器 ID、保存版本及掛載。恢復原版本和掛載再續跑。保留已有收訊，不可重置 journal 強行通過。 |

切換後至少觀察 30 分鐘，再驗收完整一輪每日換批。穩態目標為 15 個容器及 74 條現役 WS。檢查 `Down` 是否有持續未解決項目、`archive.verified_through_seq` 是否前進、`archive.pending_inputs` 與 `lag_seconds` 是否持續擴大。配額的 `windows.300`、`next_at`、各席 `loop_lag_ms`、`queue_peak`、`pending_bytes`、`docker` 記憶體及重啟次數要一併看。以相同批次及程序的兩次 `workers.*.lines.*.metrics.pings_sent` 總數差除觀察分鐘數，核對每分鐘主動探測低於原先約 948 次的四分之一。換批及重啟時分段計算。不要把服務端要求的 Pong 計成主動探測。

```bash
python3 - <<'PY'
from pathlib import Path
import json, os
from itertools import chain
p = Path("01_collector/output/raw")
j = p/".rotation.json"
job = json.loads(j.read_text()) if j.exists() else {}
target = job.get("target") or job.get("new") or json.loads((p/".active-run.json").read_text())["path"]
owner = os.getuid(), os.getgid()
for root in (p/target, p/"merged", (p/"merged/binance").resolve()):
    if not root.exists():
        continue
    wrong = []
    for f in chain([root], root.rglob("*")):
        try:
            st = f.lstat()
        except FileNotFoundError:
            continue
        if (st.st_uid, st.st_gid) != owner:
            wrong.append(os.path.relpath(f))
    print(os.path.relpath(root), "擁有者異常", len(wrong), wrong[:5])
PY
```

## 啟動

```bash
python3 01_collector/01_collect.py plan
```

**已有兩代重疊時按上節操作。只有一批舊 A/B 尚未開始交接時，使用下一節。** 空白部署才執行以下命令。它使用目前 checkout 建置，按目前帳號的 UID/GID 寫檔。重複啟動相同版本和設定會沿用當前批次。`--markets`、`--symbols` 篩選測試另用獨立資料目錄，避免污染全量歸檔。

```bash
python3 01_collector/01_collect.py start
```

## 定期輪換與磁碟回收

從舊版 `20261202T181636Z-0192151e` 首次交接時，先確認舊批仍有五組固定 A/B 及合併器。部署帳號需要 Docker 權限，並可寫入現有的 `_state` 及 `schedule.sqlite`。若舊容器以 root 寫入，先核對 `ls -ln` 的 UID/GID，使用有相同存取權的帳號執行首次交接及後續排程。避免在運行中手動搬移資料庫或 WAL。

```bash
OLD=01_collector/output/raw/20261202T181636Z-0192151e
ls -ldn "$OLD"/*/_state "$OLD"/*/_state/schedule.sqlite
python3 01_collector/01_collect.py rotate --from "$OLD"
```

`rotate` 每次推進一輪。用 `crontab -e` 加入以下一行，交接進行中也繼續執行。可用 `journalctl -t step2-rotate -n 20` 看結果。變更程式或訂閱時可用 `rotate --from <當前批次>` 立即啟動交接。新設定須涵蓋現有來源。

```cron
* * * * * cd ben/my_data_provider/tardis_sample/step2 && python3 01_collector/01_collect.py rotate 2>&1 | logger -t step2-rotate
```

| 階段 | 依據及操作 |
|---|---|
| `collecting` | 目前批次未滿 24 小時。`next_rotation` 是下次到期的 Unix 秒數。 |
| `queued` | 等待本家到期及前一家完成。不建立沒有 worker 的輸入水位。 |
| `overlap` | 新 A/B 與舊 A/B 同時運行。各家檢查掛載、映像、探針、WS 訂閱、常態行情落盤、稀疏訂閱心跳、共用 REST 成功及新兩席已驗證交付。全副本段亦須指向有效正式序號。 |
| `buffer` | 只停通過上述檢查那家舊 A/B，等 300 秒，繼續排空所有封段。固定合併器維持運行。首次升級另用舊映像完成舊歸檔，待固定入口確認接收末筆後才回收。 |
| `complete` | 每席游標、最後封段、已驗證序號和 spool 一致後回收舊 spool 及舊容器。全部完成才切換 `.active-run.json` 並清理舊專案的空網路。 |

日常輪換同時僅處理一家。滿 24 小時的新舊席位至少重疊收訊十分鐘，同映像時一般共 12 個 worker 和 5 個固定合併器。第一次從單一舊批次接手時，會暫時有 20 個 worker 和 10 個合併器。`.rotation.json` 保存每家 `phase`、`waiting` 和 `errors`。有失敗時修復所列問題，再執行 `python3 01_collector/01_collect.py rotate`。同一交接會沿用已登記的新批次及映像。

**首次升級的舊資料需保留。** 已驗證的歷史前綴沿用舊 `run_id`、序號範圍和摘要。交接期間只把新側獨有行情、不同版本及舊原文引用寫入新日檔。舊批結案後，逐段重算歸檔摘要、驗證 spool 和輸入游標，匯出 `_state/incidents.jsonl.gz`，才移除舊 `merge.sqlite`、`index_archive.sqlite` 和舊 spool。`_state/reclaim.json` 記錄結果與 `removed_bytes`。舊版原有 `schedule.sqlite` 仍服務所有新席位，`schedule-owner.json` 標示已移交。請保留該庫和舊 `manifest.json`、完整 `archive/`，備份時保留相對位置。舊庫約 199 GiB 的實際回收量以 server 收據為準。

## 首次升級失敗且候選完全沒有採集資料

若舊版主機與容器的來源路徑差異引起 `incompatible capture run`，更新程式後，以原部署帳號執行以下命令。先暫停交接排程，保留舊採集。只有舊批仍在運行、五家都在重疊階段、候選容器身分吻合且沒有任何新席位資料時才可重試。

```bash
python3 01_collector/01_collect.py rotate --from 01_collector/output/raw/20261202T181636Z-0192151e --retry-empty
```

此命令只移除核對過的候選容器，將原候選、首次建立的固定入口及交接紀錄移至 `01_collector/output/raw/.failed-<批次>/`，再建置並啟動新候選。命令在重疊階段返回。先核對新 A/B 落盤和交付，再恢復一般輪換。若已有資料或身分不符，保留現場查明原因。

## 觀察一個批次

用 `status` 查實際角色及其掛載對應的健康檔。以下 Compose 輔助命令僅用於全批已切換、沒有交接作業時的觀察和維護。固定合併器可能分屬兩個專案。

```bash
python3 01_collector/01_collect.py status
RAW=01_collector/output/raw
BATCH=$(python3 -c 'import json,os; p="01_collector/output/raw"; print(os.path.relpath(os.path.join(p,json.load(open(p+"/.active-run.json"))["path"])))')
release() { python3 -c 'import sys,json; r=json.load(open(sys.argv[1])); print(r.get("merger_projects",{}).get("binance",r["merger_project"]) if sys.argv[2]=="binance" else r[sys.argv[2]])' "$BATCH/release.json" "$1"; }
PROJECT=$(release project)
MERGER=$(release merger_project)
BINANCE_MERGER=$(release binance)
export DATA_ROOT="../../$BATCH" MERGED_ROOT="../../$RAW/merged" RAW_ROOT="../../$RAW"
dc() { docker compose -p "$PROJECT" -f 01_collector/deploy/compose.yaml "$@"; }
dbin() { docker compose -p "$BINANCE_MERGER" -f 01_collector/deploy/compose.yaml "$@"; }
dm() {
  docker compose -p "$MERGER" -f 01_collector/deploy/compose.yaml "$@" || return
  if [ "$MERGER" != "$BINANCE_MERGER" ]; then dbin "$@"; fi
}
dc ps
dm ps
dc logs --tail 30 binance-a binance-b
dbin logs --tail 30 binance
python3 -m json.tool "$RAW/merged/binance/_state/archive-health.json"
```

對照兩次 `verified_through_seq` 和 `index_maintenance.consumed_through_us`，並查看 `pending_inputs`、`pending_segments`、`active_keys`、`reusable_pages`、`rss_bytes` 和 `peak_rss_bytes`。其中 `active_keys`、`reusable_pages` 在 `index_maintenance` 內。`pending_inputs` 含尚未過緩衝的封段。空閒頁留給 SQLite 重用，庫檔大小可維持在先前的高點。磁碟仍會隨正式行情及異常收據增長。

## 健康告警與重啟

在上節的 Step2 目錄和同一個 Bash 工作階段，可用唯讀探針看此刻故障的來源。Docker 最近一次探針的時間與失敗次數可用第一行查詢。

```bash
docker inspect -f '{{.Name}} {{.State.Health.Status}} failures={{.State.Health.FailingStreak}}{{range .State.Health.Log}}{{println}}{{.End}} {{.Output}}{{end}}' "$(dc ps -q binance-a)"
dc exec -T binance-a python /app/step2/01_collector/ops/capture_health.py --input /data --slot A
dc exec -T binance-b python /app/step2/01_collector/ops/capture_health.py --input /data --slot B
dbin exec -T binance python /app/step2/01_collector/ops/capture_health.py --input /data --archive
```

| 觀察結果 | 處理方式 |
| --- | --- |
| A 的某條 WebSocket 短暫重連 | 已有觀測基準且 B 的同一來源已確認訂閱、近期有行情落盤時，給 A 60 秒恢復。超時或雙路缺乏覆蓋時，探針會列出具體來源。持續故障先修復該組連線，核對候選與 B 的行情後才換線。 |
| A 整席心跳逾時 | 超過 3 倍 `worker_timeout`（預設 60 秒），且 B 心跳正常、活躍來源有近期落盤、稀疏清算訂閱已確認，才容許 A 正常退出。兩席共用候選與冷卻狀態。兩席都異常時保留現場，排查共同網絡、磁碟或 REST 限流。 |
| 歸檔一輪超過 15 分鐘 | 先看 `merged/<交易所>/_state/archive-health.json` 的 `updated` 和 `verified_through_seq`。長輪次每隔至少 30 秒才可能寫一筆 `_state/archive-progress.json`。`merge`、`cleanup` 的 `seq` 是指定 worker 的交付序號，`archive`、`recheck` 的 `seq` 是已寫入並驗證或重新驗證的歸檔序號。短輪次可只產生完整報告。 |
| 合併器報錯或停止推進 | 明確的歸檔錯誤、已到期的排序阻塞及停封段會直接告警。兩席正常封段時，完整報告與批內進度都超過 900 秒才判停滯。先依錯誤檢查磁碟空間、權限及封段。合併器遇例外會保留待處理來源並以 5 至 60 秒退避重試。排除原因後若進程仍卡住，可只重啟該交易所的合併器。 |

`restart: unless-stopped` 在程序退出後生效。`unhealthy` 是探針結果。採集席位的受控退出另有上述條件，合併器的探針只讀取狀態。[Docker 重啟政策](https://docs.docker.com/engine/containers/start-containers-automatically/)

## 暫停與恢復

一般換批由 `rotate` 完成。不要用這些觀察用的 Compose 環境執行 `up` 或重建服務。需要整體暫停時，先確定沒有正在交接的 `.rotation.json`，暫停該 cron，使用 `dc stop -t -1` 等待 worker 封尾。保留固定合併器運行，讓最後一段通過緩衝及驗證。確認 `pending_inputs` 與 `pending_segments` 都歸零，再用 `dm stop -t -1`。恢復時先 `dm start` 再 `dc start`，確認穩定後恢復 cron。刻意停止兩席期間沒有行情保障。固定入口不執行 `--finalize` 或手動 `reclaim`。

## 收集歷史日誌與回收容器

固定 A/B 和合併器的 stdout 與 stderr 由 Docker 寫入 `json-file`，Compose 設定每檔 `10m`、每容器最多 3 檔。用 `docker logs --tail 100 <容器>` 閱讀最近輸出，用 `docker inspect -f '{{.LogPath}}' <容器>` 查實際檔案位置。每席的 `workers/{A,B}/health.json` 位於採集批次，合併器的 `_state/archive-health.json` 位於固定入口。

以下從 server 的 `tardis_sample/step2` 執行。主機腳本使用 Python 3.10+ 及 Docker CLI，預設將回收報告寫入 `01_collector/output/container-logs/cleanup.json`。

```bash
python3 01_collector/ops/container_logs.py cleanup
```

- `cleanup` 只處理 `exited`。固定席位及主管須有已結案的 manifest。舊 worker 會核對掛載、設定指紋、worker 標籤及 supervisor 的 active、candidate、retiring 角色。未隔離且仍待補交的 worker 保留。已隔離及換走的 worker 可回收，主管仍可從主機掛載補交 spool。移除前再次確認容器生命週期及角色，結果寫入 `cleanup.json`。
- 需要匯出現存日誌時，執行 `python3 01_collector/ops/container_logs.py collect`。`collect` 依入口和資料掛載跨 Compose 專案辨識 01，讀取每個存續容器從最早可讀到當下的 stdout 和 stderr。也保存 Docker 的退出碼、OOMKilled、最近的健康探針、各 run 磁碟上仍存在的輪替日誌、worker 故障檔及健康狀態。已有舊的 `docker ps -a` 清單可加 `--listed 清單.txt` 追蹤已消失的 ID，或讀取清單中使用其他掛載的 01 容器。可用 `--output` 指定匯出目錄。
- `collect.json` 的 `findings` 彙總退出碼、記憶體終止旗標、探針最後一次失敗輸出及告警事件。`cause_mentions` 是日誌中明確出現的錯誤字串。每個容器可在 `containers/<完整 ID>/latest.json` 找到證據，原文在同目錄的 `<SHA-256>.log.gz`，主機檔放在 `host/`。不同時間快照可能重疊，統計只使用當次容器快照。`listed_missing`、`scope_unverified` 和 `errors` 可用來核對蒐集範圍。

若要每 10 分鐘回收，在 server 執行 `crontab -e`，把以下一行加入一次，並依實際 checkout 調整路徑。排程使用與手動取證相同的帳號、Docker context 及輸出目錄。

```cron
*/10 * * * * cd ben/my_data_provider/tardis_sample/step2 && python3 01_collector/ops/container_logs.py cleanup >01_collector/output/container-logs/cron-last.log 2>&1
```
