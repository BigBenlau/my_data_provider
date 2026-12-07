# Step2 行情採集、正規化與對帳

Step2 支援 Binance、Bybit、OKX、Coinbase 和 Upbit。先將各交易所的原生行情保存為可重播的 JSONL，再依交易所規則轉為 Tardis 格式，最後用同一市場、商品與時間窗的參考資料對帳。

| 階段 | 輸入 | 產出 | 操作說明 |
|---|---|---|---|
| 01 原始採集 | 各市場的 WebSocket 與已設定的 REST 來源 | 每家交易所每個 UTC 接收日一個原生混合 JSONL.gz，以及歸檔收據 | [採集與監控](01_collector/README.md) |
| 02 Tardis 正規化 | `01_collector/output/raw/merged/<交易所>` 的已驗證歸檔或舊批次 | 依市場、資料類型與事件日期分檔的 CSV，以及 `normalization_report.json` | [離線重播與正規化](02_normalize_tardis/README.md) |
| 03 對帳 | 02 的 CSV 與同時間窗的 Tardis 參考資料 | `comparison.json` | [對帳指令](RUN_01_02.md#使用-03-對帳) |

三個階段各自使用所屬目錄下的 `output/`。01 的 JSONL 是重播基準，02 只讀固定入口已驗證範圍，並兼容舊版原始分段。03 使用的 Tardis 參考資料另放在 `../datasets/`。共用的讀取與協議處理位於 [common/](common/)，整體回歸測試位於 [tests/](tests/)。
