# 固定 A/B 採集部署

主機需要 Bash、Python 3.10+、Docker Engine、Compose v2 和 cron。下列指令從 server 的 Step2 目錄執行。所有資料都在專案相對路徑 `01_collector/output/raw/`。日常採集共十個 worker 和五個固定合併器，分別由兩個 Compose 專案管理。

批次指標與交接紀錄中的路徑相對於各自 JSON 所在目錄。例如 `.rotation.json` 的 `new` 是批次目錄名，`release.json` 的 `merged` 通常是 `../merged`。設定指紋使用 `exchange_info/<市場>.json` 和來源內容摘要。Compose 主機掛載以 `01_collector/deploy/compose.yaml` 所在目錄為基準。容器內掛載點由 Docker 指定。以下 cron 範例從執行帳號的家目錄起算。

## 啟動

```bash
python3 01_collector/01_collect.py plan
```

**已有舊 A/B 在運行時，直接按下一節交接。** 空白部署才執行以下命令。它使用目前 checkout 建置，按目前帳號的 UID/GID 寫檔。重複啟動相同版本和設定會沿用當前批次。`--markets`、`--symbols` 篩選測試另用獨立資料目錄，避免污染全量歸檔。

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
*/5 * * * * cd ben/my_data_provider/tardis_sample/step2 && python3 01_collector/01_collect.py rotate 2>&1 | logger -t step2-rotate
```

| 階段 | 依據及操作 |
|---|---|
| `collecting` | 目前批次未滿 24 小時。`next_rotation` 是下次到期的 Unix 秒數。 |
| `overlap` | 新 A/B 與舊 A/B 同時運行。各家檢查掛載、映像、探針、WS 訂閱、常態行情落盤、稀疏訂閱心跳、共用 REST 成功及新兩席已驗證交付。全副本段亦須指向有效正式序號。 |
| `buffer` | 只停通過上述檢查那家舊 A/B，等 300 秒，繼續排空所有封段。固定合併器維持運行。首次升級另用舊映像完成舊歸檔，待固定入口確認接收末筆後才回收。 |
| `complete` | 每席游標、最後封段、已驗證序號和 spool 一致後回收舊 spool 及舊容器。全部完成才切換 `.active-run.json` 並清理舊專案的空網路。 |

交接中最多有 20 個 worker 和 5 個固定合併器。首次從舊架構接手時會暫時多 5 個舊合併器。`.rotation.json` 保存每家 `phase`、`waiting` 和 `errors`。有失敗時修復所列問題，再執行 `python3 01_collector/01_collect.py rotate`。同一交接會沿用已登記的新批次及映像。

**首次升級的舊資料需保留。** 已驗證的歷史前綴沿用舊 `run_id`、序號範圍和摘要。交接期間只把新側獨有行情、不同版本及舊原文引用寫入新日檔。舊批結案後，逐段重算歸檔摘要、驗證 spool 和輸入游標，匯出 `_state/incidents.jsonl.gz`，才移除舊 `merge.sqlite`、`index_archive.sqlite` 和舊 spool。`_state/reclaim.json` 記錄結果與 `removed_bytes`。舊版原有 `schedule.sqlite` 仍服務所有新席位，`schedule-owner.json` 標示已移交。請保留該庫和舊 `manifest.json`、完整 `archive/`，備份時保留相對位置。舊庫約 199 GiB 的實際回收量以 server 收據為準。

## 首次升級失敗且候選完全沒有採集資料

若舊版主機與容器的來源路徑差異引起 `incompatible capture run`，更新程式後，以原部署帳號執行以下命令。先暫停交接排程，保留舊採集。只有舊批仍在運行、五家都在重疊階段、候選容器身分吻合且沒有任何新席位資料時才可重試。

```bash
python3 01_collector/01_collect.py rotate --from 01_collector/output/raw/20261202T181636Z-0192151e --retry-empty
```

此命令只移除核對過的候選容器，將原候選、首次建立的固定入口及交接紀錄移至 `01_collector/output/raw/.failed-<批次>/`，再建置並啟動新候選。命令在重疊階段返回。先核對新 A/B 落盤和交付，再恢復一般輪換。若已有資料或身分不符，保留現場查明原因。

## 觀察一個批次

下列命令僅用於觀察。首次交接尚未完成時優先顯示候選。啟動、交接一律使用 `01_collect.py`，讓程式設定每個交易所的共用排程掛載。

```bash
RAW=01_collector/output/raw
BATCH="$(python3 -c 'from pathlib import Path; import json,os,sys; p=Path(sys.argv[1]); j=p/".rotation.json"; print(os.path.relpath(p/(json.loads(j.read_text())["new"] if j.exists() else json.loads((p/".active-run.json").read_text())["path"])))' "$RAW")"
PROJECT="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["project"])' "$BATCH/release.json")"
MERGER="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["merger_project"])' "$BATCH/release.json")"
export DATA_ROOT="../../$BATCH" MERGED_ROOT="../../$RAW/merged" RAW_ROOT="../../$RAW"
dc() { docker compose -p "$PROJECT" -f 01_collector/deploy/compose.yaml "$@"; }
dm() { docker compose -p "$MERGER" -f 01_collector/deploy/compose.yaml "$@"; }
dc ps
dm ps
dc logs --tail 30 binance-a binance-b
dm logs --tail 30 binance
python3 -m json.tool "$RAW/merged/binance/_state/archive-health.json"
```

對照兩次 `verified_through_seq` 和 `index_maintenance.consumed_through_us`，並查看 `pending_inputs`、`pending_segments`、`active_keys`、`reusable_pages`、`rss_bytes` 和 `peak_rss_bytes`。其中 `active_keys`、`reusable_pages` 在 `index_maintenance` 內。`pending_inputs` 含尚未過緩衝的封段。空閒頁留給 SQLite 重用，庫檔大小可維持在先前的高點。磁碟仍會隨正式行情及異常收據增長。

## 健康告警與重啟

在上節的 Step2 目錄和同一個 Bash 工作階段，可用唯讀探針看此刻故障的來源。Docker 最近一次探針的時間與失敗次數可用第一行查詢。

```bash
docker inspect -f '{{.Name}} {{.State.Health.Status}} failures={{.State.Health.FailingStreak}}{{range .State.Health.Log}}{{println}}{{.End}} {{.Output}}{{end}}' "$(dc ps -q binance-a)"
dc exec -T binance-a python /app/step2/01_collector/ops/capture_health.py --input /data --slot A
dc exec -T binance-b python /app/step2/01_collector/ops/capture_health.py --input /data --slot B
dm exec -T binance python /app/step2/01_collector/ops/capture_health.py --input /data --archive
```

| 觀察結果 | 處理方式 |
| --- | --- |
| A 的某條 WebSocket 短暫重連 | 已有觀測基準且 B 的同一來源已確認訂閱、近期有行情落盤時，給 A 60 秒恢復。超時或雙路缺乏覆蓋時，探針會列出具體來源。持續故障先修復該組連線，核對候選與 B 的行情後才換線。 |
| A 整席心跳逾時 | 超過 3 倍 `worker_timeout`（預設 60 秒），且 B 心跳正常、活躍來源有近期落盤、稀疏清算訂閱已確認，才容許 A 正常退出。兩席共用候選與冷卻狀態。兩席都異常時保留現場，排查共同網絡、磁碟或 REST 限流。 |
| 歸檔一輪超過 15 分鐘 | 先看 `merged/<交易所>/_state/archive-health.json` 的 `updated` 和 `verified_through_seq`。長輪次每隔至少 30 秒才可能寫一筆 `_state/archive-progress.json`。`merge`、`cleanup` 的 `seq` 是指定 worker 的交付序號，`archive`、`recheck` 的 `seq` 是已寫入並驗證或重新驗證的歸檔序號。短輪次可只產生完整報告。 |
| 合併器報錯或停止推進 | 明確的歸檔錯誤、已到期的排序阻塞及停封段會直接告警。兩席正常封段時，完整報告與批內進度都超過 900 秒才判停滯。先依錯誤檢查磁碟空間、權限及封段。合併器遇例外會保留待處理來源並以 5 至 60 秒退避重試。排除原因後若進程仍卡住，可只重啟該交易所的合併器。 |

`restart: unless-stopped` 在程序退出後生效。`unhealthy` 是探針結果。採集席位的受控退出另有上述條件，合併器的探針只讀取狀態。[Docker 重啟政策](https://docs.docker.com/engine/containers/start-containers-automatically/)

## 暫停與恢復

一般換批由 `rotate` 完成。需要整體暫停時，先確定沒有正在交接的 `.rotation.json`，暫停該 cron，使用 `dc stop -t -1` 等待 worker 封尾。保留固定合併器運行，讓最後一段通過緩衝及驗證。確認 `pending_inputs` 與 `pending_segments` 都歸零，再用 `dm stop -t -1`。恢復時先 `dm start` 再 `dc start`，確認穩定後恢復 cron。刻意停止兩席期間沒有行情保障。固定入口不執行 `--finalize` 或手動 `reclaim`。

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
