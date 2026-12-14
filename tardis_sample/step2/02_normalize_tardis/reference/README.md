# Tardis 原碼核對紀錄

## 2026-12-15 深度恢復及跨批身分

本次修改前重新連線讀取 [tardis-node 57970f89d196c890f5b5ce55eda1cca0b20b1c3b](https://github.com/tardis-dev/tardis-node/tree/57970f89d196c890f5b5ce55eda1cca0b20b1c3b/src)。五個 mapper、狀態 helper、booksnapshot、orderbook、handy 和 priceleveltree 的十份原碼 SHA-256 全部與下方 12 月 10 日的永久連結及摘要表一致。未更動隨附的第三方檔案。

- [Binance](../mappers/binance.py) 與 [前序核對](../books/binance.py) 保留現貨 U ≤ last+1 ≤ u，USDⓈ-M 首次接合 U ≤ last ≤ u 或 pu = last，後續依 pu。只在最佳價或數量改變時輸出報價，時間沿用增量 E、快照 T 或原接收時間，成交仍取 T，local_timestamp 仍為原接收時間。缺少合法雙邊、越界或前序未接通時不發布不可信報價。
- 上游緩存 2,000 筆，對後續人工快照有不同限制。本地保留每商品 20,000 筆磁碟環形索引，按 request_started_us 與 generation 區分候選，既有簿斷鏈時仍能重播等待中的增量，允許後續新快照重新接合。成功恢復只清掉已被跨過的待核對增量，保留原缺口與前後序號。來源失效或獨立 run 邊界清空狀態，正式歸檔內日常輪換不中斷。分支驗證與品質警告為本地擴充。
- [設定區間](../../common/contracts.py) 與 [報告](../replay_report.py) 分開保存正式歸檔、採集版本及 cohort。Bybit、OKX、Coinbase、Upbit 的欄位、事件時間、接收時間、缺值處理、ticker 變化觸發及訂單簿重置沿用既有規則。離線驗收對照固定資料及恢復案例，不據此聲稱所有輸出均與上游逐列相同。

## 2026-12-14 五批重構

每批修改前連線讀取 [tardis-node 57970f89d196c890f5b5ce55eda1cca0b20b1c3b](https://github.com/tardis-dev/tardis-node/commit/57970f89d196c890f5b5ce55eda1cca0b20b1c3b) 的十份檔案。永久連結與 SHA-256 均與下方 12 月 10 日表相同。報告保留原有隨附版本，另記實際核對版本和本地實作指紋。

- 第1批　[USD-M 主鏈](../books/forks.py) 仍依 U/u 或 pu 接合、E 及原接收時間輸出，快照取 T 或接收時間。一檔價量變化才輸出。上游緩存 2,000，本地使用既有 20,000 上限，換線及換代隔離，另驗證匯合時兩邊所有價位。無法證明時停輸。未改 ticker 欄位、空值與重置。

- 第2批　[重播計畫](../replay_report.py) 查驗採集半開區間，右界依收據和已核驗水位取值，保留顯式交接。五個 mapper 的時間欄位、缺值、變動觸發、緩存與重置均未改動。

- 第3批　[版本水位](../../common/contracts.py) 與 [歷史重播](../history_input.py) 保留首個合格版本，另支援 latest、指定序號。Binance 舊快照只依請求控制與世代，新式沿用 request_started_us。Bybit T/ts、OKX ts 及兩種成交粒度、Coinbase ISO 與 Upbit 毫秒或微秒、各 ticker 變更觸發和接收回退均維持現行差異。CSV 封存後逐檔計算摘要。

- 第4批　[重播協調](../coordinator.py)、[欄位執行](../mapping.py)、[訂單簿](../books/core.py) 與 [CSV](../csv_output.py) 分離。重新比對十份相同內容，價量、事件時間、接收時間、缺值與觸發條件均未變，繼續採用嚴格重建與原有重置政策。

- 第5批　複核 Bybit 快照與失序增量、Binance 快照及深度更新的事件時間、空值與觸發條件。修訂日共用完整暖機，維持本地按原生順序重排、分岔須證明匯合及快照有效才發行情的差異。未以接收餘量截斷訂單簿狀態。再次下載同一版十檔後調整 [Binance 文字解碼](../mappers/binance.py)，沿用 Decimal、舊版位元組解碼與原有欄位。

## 2026-12-10 歷史歸檔接續即時封段

已重新取得同一 GitHub commit 的十份原碼並計算 SHA-256，與 12 月 8 日核對的十份內容逐一相同。本次改動在歷史歸檔入口與輸入證據的選取。Binance trade 取 T、一檔取 E 或接收時間，Bybit 與 OKX 依原生事件時間、各市場的價量與空值規則輸出。Coinbase 各 session 的時間回退、Upbit 快照、成交方向及接收時間保留既有映射。連續交界保留快照、增量與 ticker 狀態，分離時段重新建簿。歷史序號與後續 live 原序號的對應記入正規化報告。[上游版本](https://github.com/tardis-dev/tardis-node/commit/57970f89d196c890f5b5ce55eda1cca0b20b1c3b) · [輸入銜接](../history_input.py)

上游 OKX 映射接受 trades 與 trades-all。歷史整理按逐筆 ID 範圍及精確總量處理重疊，無法確認的聚合原文附有歷史證據標記，02 在 CSV 留下已觀察的逐筆成交並統計爭議聚合數。原有 Coinbase 非正時間回退及 Binance 空邊價量處理與上游的差異沿用 12 月 8 日紀錄。[本地重播](../normalization.py) · [歷史成交核對](../../raw_history/publish/matching.py)

| 上游原檔 | SHA-256 |
|---|---|
| [mappers/binance.ts](https://github.com/tardis-dev/tardis-node/blob/57970f89d196c890f5b5ce55eda1cca0b20b1c3b/src/mappers/binance.ts) | `f48ac6607ab8853170fdea06281d78da97e5705d37002289d88fd1dbd0a4e390` |
| [mappers/bybit.ts](https://github.com/tardis-dev/tardis-node/blob/57970f89d196c890f5b5ce55eda1cca0b20b1c3b/src/mappers/bybit.ts) | `8d509c8a3a5175db9284ab13f58c2bc868d81f5bc78a6fb1bfb808d942a27016` |
| [mappers/okex.ts](https://github.com/tardis-dev/tardis-node/blob/57970f89d196c890f5b5ce55eda1cca0b20b1c3b/src/mappers/okex.ts) | `e43289c5dcc10bb89908df1b7017a43093a954f4f9f2e84a2209070ba884a5fe` |
| [mappers/coinbase.ts](https://github.com/tardis-dev/tardis-node/blob/57970f89d196c890f5b5ce55eda1cca0b20b1c3b/src/mappers/coinbase.ts) | `ef1ba10e17db3c1b10d8cfa14d27276349df0a44cefa8e88813f9dad2523f679` |
| [mappers/upbit.ts](https://github.com/tardis-dev/tardis-node/blob/57970f89d196c890f5b5ce55eda1cca0b20b1c3b/src/mappers/upbit.ts) | `42e41efa1a6a426d0974c5205d669d1b6a3f52f0f693e9bc89dc62424c2212ac` |
| [mappers/mapper.ts](https://github.com/tardis-dev/tardis-node/blob/57970f89d196c890f5b5ce55eda1cca0b20b1c3b/src/mappers/mapper.ts) | `e9c01b6c1e94a78d70b811619bd996136d1e0245e344a6d64a3114541868328a` |
| [computable/booksnapshot.ts](https://github.com/tardis-dev/tardis-node/blob/57970f89d196c890f5b5ce55eda1cca0b20b1c3b/src/computable/booksnapshot.ts) | `26d66e07d0e0e8340956df38e41bc57323c578a2479fa040a344f7af0d9baf02` |
| [orderbook.ts](https://github.com/tardis-dev/tardis-node/blob/57970f89d196c890f5b5ce55eda1cca0b20b1c3b/src/orderbook.ts) | `6b3cf366991605e84d0007d649bb891e38db6e021132325a32d922a34ed70069` |
| [handy.ts](https://github.com/tardis-dev/tardis-node/blob/57970f89d196c890f5b5ce55eda1cca0b20b1c3b/src/handy.ts) | `0fe435bac00b1e86d902643f26049945573ad3b566eb5e4574967c142e6c5474` |
| [priceleveltree.ts](https://github.com/tardis-dev/tardis-node/blob/57970f89d196c890f5b5ce55eda1cca0b20b1c3b/src/priceleveltree.ts) | `3b1da947f1b7b24f621c4e1a7fed50f5d3cdb8596c643b936288992d598dd99c` |

## 2026-12-08 Coinbase 多來源簿與重播期間的歸檔身分

對照 [GitHub 0f1521cca50f84f18523b27b143d7a9db41fb315](https://github.com/tardis-dev/tardis-node/commit/0f1521cca50f84f18523b27b143d7a9db41fb315)。報告的 `reviewed_upstream_commit` 標示此次檢視，`commit` 與 `sources` 仍指向本地保存的映射基準。未改動第三方檔案。

[Coinbase](../mappers/coinbase.py) 與 [PendingBooks](../books/pending.py) 共用來源簿。每商品最近六份在記憶體，其他來源寫入此次重播的暫存表。保留十進位價量、最後有效時間、ready 和原文 seq。快照重建，零量刪檔，一檔價量變更才輸出。缺段、切換 run 或重置時同步失效。[重播](../normalization.py) 固定實體目錄與 run_id。CSV 的 local_timestamp 仍是原文接收時間，跨來源維持原先時間及同時刻的選擇。

有意保留既有差異。新版上游 Coinbase 會以有效快照初始化時間，非正的增量時間可回退到前值或本機時間。本地仍以各 session 的有效增量時間回退，無前值時略過，缺少或負數快照時間使用本機時間。Binance trade 用 T，一檔用 E 或接收時間，沒有引入新版 asQuoteSideOrUndefined 的空邊轉換。其餘市場的欄位、快照銜接、ticker 變動觸發及缺值政策維持原狀。上游共用價位樹與本地十進位價位堆實作不同。

| 原檔 | SHA-256 |
|---|---|
| [mappers/binance.ts](https://github.com/tardis-dev/tardis-node/blob/0f1521cca50f84f18523b27b143d7a9db41fb315/src/mappers/binance.ts) | `f48ac6607ab8853170fdea06281d78da97e5705d37002289d88fd1dbd0a4e390` |
| [mappers/coinbase.ts](https://github.com/tardis-dev/tardis-node/blob/0f1521cca50f84f18523b27b143d7a9db41fb315/src/mappers/coinbase.ts) | `ef1ba10e17db3c1b10d8cfa14d27276349df0a44cefa8e88813f9dad2523f679` |
| [mappers/mapper.ts](https://github.com/tardis-dev/tardis-node/blob/0f1521cca50f84f18523b27b143d7a9db41fb315/src/mappers/mapper.ts) | `e9c01b6c1e94a78d70b811619bd996136d1e0245e344a6d64a3114541868328a` |
| [computable/booksnapshot.ts](https://github.com/tardis-dev/tardis-node/blob/0f1521cca50f84f18523b27b143d7a9db41fb315/src/computable/booksnapshot.ts) | `26d66e07d0e0e8340956df38e41bc57323c578a2479fa040a344f7af0d9baf02` |
| [orderbook.ts](https://github.com/tardis-dev/tardis-node/blob/0f1521cca50f84f18523b27b143d7a9db41fb315/src/orderbook.ts) | `6b3cf366991605e84d0007d649bb891e38db6e021132325a32d922a34ed70069` |
| [handy.ts](https://github.com/tardis-dev/tardis-node/blob/0f1521cca50f84f18523b27b143d7a9db41fb315/src/handy.ts) | `0fe435bac00b1e86d902643f26049945573ad3b566eb5e4574967c142e6c5474` |
| [priceleveltree.ts](https://github.com/tardis-dev/tardis-node/blob/0f1521cca50f84f18523b27b143d7a9db41fb315/src/priceleveltree.ts) | `3b1da947f1b7b24f621c4e1a7fed50f5d3cdb8596c643b936288992d598dd99c` |
| [mappers/bybit.ts](https://github.com/tardis-dev/tardis-node/blob/0f1521cca50f84f18523b27b143d7a9db41fb315/src/mappers/bybit.ts) | `8d509c8a3a5175db9284ab13f58c2bc868d81f5bc78a6fb1bfb808d942a27016` |
| [mappers/okex.ts](https://github.com/tardis-dev/tardis-node/blob/0f1521cca50f84f18523b27b143d7a9db41fb315/src/mappers/okex.ts) | `e43289c5dcc10bb89908df1b7017a43093a954f4f9f2e84a2209070ba884a5fe` |
| [mappers/upbit.ts](https://github.com/tardis-dev/tardis-node/blob/0f1521cca50f84f18523b27b143d7a9db41fb315/src/mappers/upbit.ts) | `42e41efa1a6a426d0974c5205d669d1b6a3f52f0f693e9bc89dc62424c2212ac` |

## 2026-12-07 固定歸檔入口與跨批重播

重新核對 GitHub commit `4e98c599026c2b40c36dbee9679fe03d830dddef` 的九份原碼，內容與本地檔逐位元組相同。Binance 成交使用 T、t、m 及 p/q，接收時間另列。一檔以 E 為事件時間，缺 E 時回退至接收時間。歸檔去重只在 Binance trade 比較時排除 data.E。五家沿用各自快照、增量接合、最佳價量觸發與 ticker 合併規則。固定入口先凍結已驗證的正式序號，跨採集批次不額外重設 mapper。接收日期分檔與 CSV 事件日期獨立。[輸入驗證](../replay_input.py) · [原文引用](../../common/legacy_archive.py) · [報告及映射](../normalization.py) · [Binance](../mappers/binance.py)

| 原檔 | SHA-256 |
|---|---|
| [binance.ts](https://github.com/tardis-dev/tardis-node/blob/4e98c599026c2b40c36dbee9679fe03d830dddef/src/mappers/binance.ts) | `819260e0bee154a61b8dcbfb448bfa65276c14db4b57999d69528ba7daa6bf9e` |
| [bybit.ts](https://github.com/tardis-dev/tardis-node/blob/4e98c599026c2b40c36dbee9679fe03d830dddef/src/mappers/bybit.ts) | `1c2f4d1aace0bc22b4d5203031eb59c1d159596b269bbcf3eedc87ca0fa7617f` |
| [okex.ts](https://github.com/tardis-dev/tardis-node/blob/4e98c599026c2b40c36dbee9679fe03d830dddef/src/mappers/okex.ts) | `89cca5ab9fb87fed5238a83fe0f7777678c26e424969813a6204a1ffbc6432d0` |
| [coinbase.ts](https://github.com/tardis-dev/tardis-node/blob/4e98c599026c2b40c36dbee9679fe03d830dddef/src/mappers/coinbase.ts) | `a1ca942e3e1a50279f11221d931e14d412c234e3fc5c5b45d61698b790142edf` |
| [upbit.ts](https://github.com/tardis-dev/tardis-node/blob/4e98c599026c2b40c36dbee9679fe03d830dddef/src/mappers/upbit.ts) | `42e41efa1a6a426d0974c5205d669d1b6a3f52f0f693e9bc89dc62424c2212ac` |
| [mapper.ts](https://github.com/tardis-dev/tardis-node/blob/4e98c599026c2b40c36dbee9679fe03d830dddef/src/mappers/mapper.ts) | `e9c01b6c1e94a78d70b811619bd996136d1e0245e344a6d64a3114541868328a` |
| [booksnapshot.ts](https://github.com/tardis-dev/tardis-node/blob/4e98c599026c2b40c36dbee9679fe03d830dddef/src/computable/booksnapshot.ts) | `f70998cdb502ba88864d951c36cc5ccdb8c19f7cec43346940fad0aa3a9d4ac9` |
| [orderbook.ts](https://github.com/tardis-dev/tardis-node/blob/4e98c599026c2b40c36dbee9679fe03d830dddef/src/orderbook.ts) | `960febd312668d6a43ec38d95d2c15abb9bd374338dadf8dbaae8701bd29b576` |
| [handy.ts](https://github.com/tardis-dev/tardis-node/blob/4e98c599026c2b40c36dbee9679fe03d830dddef/src/handy.ts) | `17c69e74ccdd15dc95495cab0c3dc50fa74b80c51837d84ada2017aadf855d4a` |

## 2026-12-04 Binance 一檔與多程序重播

本次從 GitHub 解析 master 為 `4e98c599026c2b40c36dbee9679fe03d830dddef`，重新下載下列四個原檔並核對 SHA-256 與本地參考檔。

| 原檔 | SHA-256 |
|---|---|
| [binance.ts](https://github.com/tardis-dev/tardis-node/blob/4e98c599026c2b40c36dbee9679fe03d830dddef/src/mappers/binance.ts) | `819260e0bee154a61b8dcbfb448bfa65276c14db4b57999d69528ba7daa6bf9e` |
| [mapper.ts](https://github.com/tardis-dev/tardis-node/blob/4e98c599026c2b40c36dbee9679fe03d830dddef/src/mappers/mapper.ts) | `e9c01b6c1e94a78d70b811619bd996136d1e0245e344a6d64a3114541868328a` |
| [booksnapshot.ts](https://github.com/tardis-dev/tardis-node/blob/4e98c599026c2b40c36dbee9679fe03d830dddef/src/computable/booksnapshot.ts) | `f70998cdb502ba88864d951c36cc5ccdb8c19f7cec43346940fad0aa3a9d4ac9` |
| [orderbook.ts](https://github.com/tardis-dev/tardis-node/blob/4e98c599026c2b40c36dbee9679fe03d830dddef/src/orderbook.ts) | `960febd312668d6a43ec38d95d2c15abb9bd374338dadf8dbaae8701bd29b576` |

上游原生一檔每筆映射 A/a/b/B，事件時鐘取 E，缺 E 時使用接收時間。本地持續要求四個有限價量及有效更新序號 u，使用 Decimal 保存十進位精度。本次把協議驗證得到的四個 Decimal 直接交給映射。UTC 檔名重用同日的格式化結果，接收時間及事件時間各自判定日期。[協議檢查](../../common/binance.py) · [Binance 映射](../mappers/binance.py) · [時間窗與 CSV](../normalization.py)

上游快照重設兩側價位，簿就緒後才套用增量，零間隔報價在一檔變動時產生。衍生品 ticker 在欄位變動時產生，現有事件時間取較新者。本地另核對 Binance 快照世代、增量序號接合與缺段失效，成交索引保留來源及內容衝突。各市場及商品在單一 worker 內依提交順序使用相同的簿及 ticker 實作。跨來源交接仍按既有規則配對列及保留接收時間。[深度接合](../books/binance.py) · [商品分工](../binance_workers.py) · [交接配對](../handover.py)

## 2026-12-03 成交衝突與來源身分

重新抓取的九個上游檔逐位元組符合下表 SHA-256，commit 為 `9163e5dc6aa0ffa8f97187230dcf4c36a936a7a5`。Binance 原生 `@trade` 的事件時間 T、主動方向 m、價量 p/q、成交 ID t 及場外過濾沿用上游。本地針對 A/B 與 run 交接去除完全一致的成交版本，保留同 ID 不同內容，並在品質報告列出兩側來源。 [BinanceTradesMapper](https://github.com/tardis-dev/tardis-node/blob/9163e5dc6aa0ffa8f97187230dcf4c36a936a7a5/src/mappers/binance.ts#L57-L101)

## 2026-12-02 跨段重播、時間窗與缺口歸屬

本次重新從 GitHub 讀取同一 commit 的九份檔案，各原檔 SHA-256 見下表。五家 mapper 的事件時間、接收時間、空值、簿及 ticker 輸出觸發已核對。可銜接的快照前增量由本地磁碟暫存並按原生更新條件重播；來源失效與 session 重置中止相依簿。缺少時間的既有 fallback 另記報告。UTC 接收緩衝、事件日修訂及原生來源覆蓋屬本地批次流程。

| 核對的上游原檔 | SHA-256 |
|---|---|
| [binance.ts](https://github.com/tardis-dev/tardis-node/blob/9163e5dc6aa0ffa8f97187230dcf4c36a936a7a5/src/mappers/binance.ts) | `819260e0bee154a61b8dcbfb448bfa65276c14db4b57999d69528ba7daa6bf9e` |
| [booksnapshot.ts](https://github.com/tardis-dev/tardis-node/blob/9163e5dc6aa0ffa8f97187230dcf4c36a936a7a5/src/computable/booksnapshot.ts) | `f70998cdb502ba88864d951c36cc5ccdb8c19f7cec43346940fad0aa3a9d4ac9` |
| [bybit.ts](https://github.com/tardis-dev/tardis-node/blob/9163e5dc6aa0ffa8f97187230dcf4c36a936a7a5/src/mappers/bybit.ts) | `1c2f4d1aace0bc22b4d5203031eb59c1d159596b269bbcf3eedc87ca0fa7617f` |
| [coinbase.ts](https://github.com/tardis-dev/tardis-node/blob/9163e5dc6aa0ffa8f97187230dcf4c36a936a7a5/src/mappers/coinbase.ts) | `a1ca942e3e1a50279f11221d931e14d412c234e3fc5c5b45d61698b790142edf` |
| [handy.ts](https://github.com/tardis-dev/tardis-node/blob/9163e5dc6aa0ffa8f97187230dcf4c36a936a7a5/src/handy.ts) | `17c69e74ccdd15dc95495cab0c3dc50fa74b80c51837d84ada2017aadf855d4a` |
| [mapper.ts](https://github.com/tardis-dev/tardis-node/blob/9163e5dc6aa0ffa8f97187230dcf4c36a936a7a5/src/mappers/mapper.ts) | `e9c01b6c1e94a78d70b811619bd996136d1e0245e344a6d64a3114541868328a` |
| [okex.ts](https://github.com/tardis-dev/tardis-node/blob/9163e5dc6aa0ffa8f97187230dcf4c36a936a7a5/src/mappers/okex.ts) | `89cca5ab9fb87fed5238a83fe0f7777678c26e424969813a6204a1ffbc6432d0` |
| [orderbook.ts](https://github.com/tardis-dev/tardis-node/blob/9163e5dc6aa0ffa8f97187230dcf4c36a936a7a5/src/orderbook.ts) | `960febd312668d6a43ec38d95d2c15abb9bd374338dadf8dbaae8701bd29b576` |
| [upbit.ts](https://github.com/tardis-dev/tardis-node/blob/9163e5dc6aa0ffa8f97187230dcf4c36a936a7a5/src/mappers/upbit.ts) | `42e41efa1a6a426d0974c5205d669d1b6a3f52f0f693e9bc89dc62424c2212ac` |

## 2026-12-02 五家交易所的 channel 歸檔重播

本次排序及重播核對使用同一上游 commit `59d92e6b8673668b88ce2d0ebd3fa8ed8b2b5dec`。五家交易所 mapper 都以合併後的原始輸入順序驅動狀態。02 從各 channel 分卷取出原始封裝後，以原 `seq` 回復這個順序，保留事件時間、接收時間、原始數值與空值。分卷及 UTC 換日不觸發重置。既有快照緩存、簿缺口重置、ticker 更新與成交輸出規則繼續適用。上游 `booksnapshot.ts` 的分組價格取整改動適用於使用價格分組的訂單簿，本地 quotes 讀取未分組的最佳一檔。[02 輸入](../replay_input.py) · [分卷讀取](../../common/channel_archive.py) · [五家重播驗收](../../tests/test_channel_archive.py)

| 核對的上游原檔 | SHA-256 |
|---|---|
| [binance.ts](https://github.com/tardis-dev/tardis-node/blob/59d92e6b8673668b88ce2d0ebd3fa8ed8b2b5dec/src/mappers/binance.ts) | `819260e0bee154a61b8dcbfb448bfa65276c14db4b57999d69528ba7daa6bf9e` |
| [booksnapshot.ts](https://github.com/tardis-dev/tardis-node/blob/59d92e6b8673668b88ce2d0ebd3fa8ed8b2b5dec/src/computable/booksnapshot.ts) | `f70998cdb502ba88864d951c36cc5ccdb8c19f7cec43346940fad0aa3a9d4ac9` |
| [bybit.ts](https://github.com/tardis-dev/tardis-node/blob/59d92e6b8673668b88ce2d0ebd3fa8ed8b2b5dec/src/mappers/bybit.ts) | `1c2f4d1aace0bc22b4d5203031eb59c1d159596b269bbcf3eedc87ca0fa7617f` |
| [coinbase.ts](https://github.com/tardis-dev/tardis-node/blob/59d92e6b8673668b88ce2d0ebd3fa8ed8b2b5dec/src/mappers/coinbase.ts) | `a1ca942e3e1a50279f11221d931e14d412c234e3fc5c5b45d61698b790142edf` |
| [handy.ts](https://github.com/tardis-dev/tardis-node/blob/59d92e6b8673668b88ce2d0ebd3fa8ed8b2b5dec/src/handy.ts) | `17c69e74ccdd15dc95495cab0c3dc50fa74b80c51837d84ada2017aadf855d4a` |
| [mapper.ts](https://github.com/tardis-dev/tardis-node/blob/59d92e6b8673668b88ce2d0ebd3fa8ed8b2b5dec/src/mappers/mapper.ts) | `e9c01b6c1e94a78d70b811619bd996136d1e0245e344a6d64a3114541868328a` |
| [okex.ts](https://github.com/tardis-dev/tardis-node/blob/59d92e6b8673668b88ce2d0ebd3fa8ed8b2b5dec/src/mappers/okex.ts) | `89cca5ab9fb87fed5238a83fe0f7777678c26e424969813a6204a1ffbc6432d0` |
| [orderbook.ts](https://github.com/tardis-dev/tardis-node/blob/59d92e6b8673668b88ce2d0ebd3fa8ed8b2b5dec/src/orderbook.ts) | `960febd312668d6a43ec38d95d2c15abb9bd374338dadf8dbaae8701bd29b576` |
| [upbit.ts](https://github.com/tardis-dev/tardis-node/blob/59d92e6b8673668b88ce2d0ebd3fa8ed8b2b5dec/src/mappers/upbit.ts) | `42e41efa1a6a426d0974c5205d669d1b6a3f52f0f693e9bc89dc62424c2212ac` |

## 2026-12-02 Coinbase 現貨原生一檔的滾動統計變體

本次核對上游 6fe21869ae632eda54e98f07a2f97b1d92e18b22，六個檔案的 SHA-256 均與工作區參考副本相符。

| 固定版本原檔 | SHA-256 |
|---|---|
| [coinbase.ts](https://github.com/tardis-dev/tardis-node/blob/6fe21869ae632eda54e98f07a2f97b1d92e18b22/src/mappers/coinbase.ts) | `a1ca942e3e1a50279f11221d931e14d412c234e3fc5c5b45d61698b790142edf` |
| [binance.ts](https://github.com/tardis-dev/tardis-node/blob/6fe21869ae632eda54e98f07a2f97b1d92e18b22/src/mappers/binance.ts) | `819260e0bee154a61b8dcbfb448bfa65276c14db4b57999d69528ba7daa6bf9e` |
| [mapper.ts](https://github.com/tardis-dev/tardis-node/blob/6fe21869ae632eda54e98f07a2f97b1d92e18b22/src/mappers/mapper.ts) | `e9c01b6c1e94a78d70b811619bd996136d1e0245e344a6d64a3114541868328a` |
| [booksnapshot.ts](https://github.com/tardis-dev/tardis-node/blob/6fe21869ae632eda54e98f07a2f97b1d92e18b22/src/computable/booksnapshot.ts) | `ff176e69039a3c9d85de13973013a677e8e189fe892d4a07df341ed9d07770a1` |
| [orderbook.ts](https://github.com/tardis-dev/tardis-node/blob/6fe21869ae632eda54e98f07a2f97b1d92e18b22/src/orderbook.ts) | `960febd312668d6a43ec38d95d2c15abb9bd374338dadf8dbaae8701bd29b576` |
| [handy.ts](https://github.com/tardis-dev/tardis-node/blob/6fe21869ae632eda54e98f07a2f97b1d92e18b22/src/handy.ts) | `17c69e74ccdd15dc95495cab0c3dc50fa74b80c51837d84ada2017aadf855d4a` |

上游對每個原生 ticker 輸出一列，只取最佳買賣價量與原文時間，欄位缺失留空，無時間或負時間使用接收時間。本地 supervisor 的兩路原文可能保存同序號、僅滾動成交量不同的變體。新版 [Coinbase mapper](../mappers/coinbase.py) 於合併來源內，當 supervisor 標記 `rolling_statistics_variant` 且近期已處理同序號、同有效事件時間與四個相同一檔欄位，才略過此副本並計數。保留首筆接收時間。每商品／邏輯 session 保留最近 4096 個身分，換線、簿狀態重置或快取淘汰後保留第一筆。此規則僅適用原生 ticker；L2 快照與增量沿用原有邏輯。覆蓋證據與相反案例見[重播測試](../../tests/test_normalize_markets.py)。

## 2026-11-30 Binance 現貨與期貨的來源範圍

核對的上游 commit 為 `d2d67d15695a00f428599da5afc44f650155e7cb`。Binance 現貨註冊成交、深度與原生一檔，期貨另註冊衍生品 ticker 及清算。四份上游原檔與本地核對副本逐位元組一致。

| 原檔 | SHA-256 |
|---|---|
| [binance.ts](https://github.com/tardis-dev/tardis-node/blob/d2d67d15695a00f428599da5afc44f650155e7cb/src/mappers/binance.ts) | `819260e0bee154a61b8dcbfb448bfa65276c14db4b57999d69528ba7daa6bf9e` |
| [mapper.ts](https://github.com/tardis-dev/tardis-node/blob/d2d67d15695a00f428599da5afc44f650155e7cb/src/mappers/mapper.ts) | `e9c01b6c1e94a78d70b811619bd996136d1e0245e344a6d64a3114541868328a` |
| [booksnapshot.ts](https://github.com/tardis-dev/tardis-node/blob/d2d67d15695a00f428599da5afc44f650155e7cb/src/computable/booksnapshot.ts) | `ff176e69039a3c9d85de13973013a677e8e189fe892d4a07df341ed9d07770a1` |
| [orderbook.ts](https://github.com/tardis-dev/tardis-node/blob/d2d67d15695a00f428599da5afc44f650155e7cb/src/orderbook.ts) | `960febd312668d6a43ec38d95d2c15abb9bd374338dadf8dbaae8701bd29b576` |

本地重播依市場及原生頻道選取輸入。現貨 24 小時 ticker 直接跳過，額外的部分深度連線也不會觸發完整訂單簿重置。完整增量深度兼容歷史 `depth` 名稱及帶頻率的訂閱名稱。有效行情沿用既有價量與空值映射、事件和接收微秒、快照序號銜接及最佳一檔變動才輸出 quotes 的規則。[本地 Binance mapper](../mappers/binance.py) · [混合頻道重播測試](../tests/test_replay_options.py)

## 2026-11-29 OKX 逐筆成交、永續清算與指數價

本次從 GitHub 核對 commit `887119d3419507dc6a1a7951b693b7b90ed2fb50` 的 [okex.ts](https://github.com/tardis-dev/tardis-node/blob/887119d3419507dc6a1a7951b693b7b90ed2fb50/src/mappers/okex.ts)、[mapper.ts](https://github.com/tardis-dev/tardis-node/blob/887119d3419507dc6a1a7951b693b7b90ed2fb50/src/mappers/mapper.ts)、[booksnapshot.ts](https://github.com/tardis-dev/tardis-node/blob/887119d3419507dc6a1a7951b693b7b90ed2fb50/src/computable/booksnapshot.ts) 及 [orderbook.ts](https://github.com/tardis-dev/tardis-node/blob/887119d3419507dc6a1a7951b693b7b90ed2fb50/src/orderbook.ts)。四檔 SHA-256 與下節同一 commit 的表格一致。

11 月 30 日補核同一版本的 [Binance 基準 mapper](https://github.com/tardis-dev/tardis-node/blob/887119d3419507dc6a1a7951b693b7b90ed2fb50/src/mappers/binance.ts)，SHA-256 為 `819260e0bee154a61b8dcbfb448bfa65276c14db4b57999d69528ba7daa6bf9e`。Binance 的變更在 01 的 REST 快照排程。

[OKX mapper](../mappers/okx.py) 對新版 trades-all 取原生 tradeId、side、px、sz、ts，合約數量保留張數，舊 run 仍讀聚合 trades。有效的 idxPx 先按標的暫存，在後續衍生品行情更新時寫入 index_price。尚未收到指數時欄位留空。清算略過每條交易所連線的首次推送，再逐筆取 details 的 bkPx、sz、side、ts，ID 留空。事件時間由毫秒轉為微秒，接收時間取該封包的本機時間。L2 沿用原有快照及 prevSeqId 銜接規則。

本地採集同時使用兩路連線，清算首包按各自訂閱標記。即使首包只含未設定商品，也會消耗該次首次標記。其後缺少可靠 ID 的清算仍可能含兩路的重複觀察。指數和 ticker 在來源重置時重新暖機。覆蓋逐筆成交、清算及指數更新時機的案例見[固定資料測試](../../tests/test_normalize_markets.py)。

## 2026-11-28 雙 run 完整重播與重疊列配對

本次從 GitHub master 取得 `887119d3419507dc6a1a7951b693b7b90ed2fb50` 並核對下列九份原碼。相較上次核對，mapper.ts 在 MapperFactory 加入選用的 getLatest 型別宣告，其他八份檔案位元組一致。[上游固定版本](https://github.com/tardis-dev/tardis-node/tree/887119d3419507dc6a1a7951b693b7b90ed2fb50/src)

| 上游原始檔 | SHA-256 |
|---|---|
| [binance.ts](https://github.com/tardis-dev/tardis-node/blob/887119d3419507dc6a1a7951b693b7b90ed2fb50/src/mappers/binance.ts) | `819260e0bee154a61b8dcbfb448bfa65276c14db4b57999d69528ba7daa6bf9e` |
| [bybit.ts](https://github.com/tardis-dev/tardis-node/blob/887119d3419507dc6a1a7951b693b7b90ed2fb50/src/mappers/bybit.ts) | `1c2f4d1aace0bc22b4d5203031eb59c1d159596b269bbcf3eedc87ca0fa7617f` |
| [okex.ts](https://github.com/tardis-dev/tardis-node/blob/887119d3419507dc6a1a7951b693b7b90ed2fb50/src/mappers/okex.ts) | `89cca5ab9fb87fed5238a83fe0f7777678c26e424969813a6204a1ffbc6432d0` |
| [coinbase.ts](https://github.com/tardis-dev/tardis-node/blob/887119d3419507dc6a1a7951b693b7b90ed2fb50/src/mappers/coinbase.ts) | `a1ca942e3e1a50279f11221d931e14d412c234e3fc5c5b45d61698b790142edf` |
| [upbit.ts](https://github.com/tardis-dev/tardis-node/blob/887119d3419507dc6a1a7951b693b7b90ed2fb50/src/mappers/upbit.ts) | `42e41efa1a6a426d0974c5205d669d1b6a3f52f0f693e9bc89dc62424c2212ac` |
| [mapper.ts](https://github.com/tardis-dev/tardis-node/blob/887119d3419507dc6a1a7951b693b7b90ed2fb50/src/mappers/mapper.ts) | `e9c01b6c1e94a78d70b811619bd996136d1e0245e344a6d64a3114541868328a` |
| [booksnapshot.ts](https://github.com/tardis-dev/tardis-node/blob/887119d3419507dc6a1a7951b693b7b90ed2fb50/src/computable/booksnapshot.ts) | `ff176e69039a3c9d85de13973013a677e8e189fe892d4a07df341ed9d07770a1` |
| [orderbook.ts](https://github.com/tardis-dev/tardis-node/blob/887119d3419507dc6a1a7951b693b7b90ed2fb50/src/orderbook.ts) | `960febd312668d6a43ec38d95d2c15abb9bd374338dadf8dbaae8701bd29b576` |
| [handy.ts](https://github.com/tardis-dev/tardis-node/blob/887119d3419507dc6a1a7951b693b7b90ed2fb50/src/handy.ts) | `17c69e74ccdd15dc95495cab0c3dc50fa74b80c51837d84ada2017aadf855d4a` |

兩個來源由 `normalization.py` 各自使用同一家 mapper，沿用原生事件時間、缺時間時的既有回退、接收微秒、欄位空值和報價觸發條件。快照、深度序號、衍生品 ticker 及成交去重各自在自己的 run 內重建。`handover.py` 比較兩邊輸出的每日 CSV，依事件時間及除接收時間以外的所有欄位逐份配對。匹配保留舊 run 的接收時間；單邊行情及同時間內容差異均保留。本地的逐筆深度接合檢查、Decimal 精度與跨來源 CSV 配對屬於本地處理規則。相同時間、相同可觀察欄位的無 ID 事件依出現次數配對，無法從 CSV 區分實際身分。[合併案例](../tests/test_handover.py)

## 2026-11-27 雙 run 升級交接（歷史版本）

當時使用 `b75d1c5788c1724dbc6b73be0e1db2a158f93f57` 的五家 mapper 及四份共用原碼，SHA-256 見下方「副本去重與跨盤重播」。該版以事件時間切分兩個來源，各自從快照暖機，並讓指定來源使用成交索引。11 月 28 日起改用上節的完整重播及逐列配對。[當時核對的上游版本](https://github.com/tardis-dev/tardis-node/tree/b75d1c5788c1724dbc6b73be0e1db2a158f93f57/src)

## 2026-11-27 採集與正規化函式註解

重新讀取 GitHub 的五家交易所 mapper、ticker 狀態 helper、BookSnapshot、OrderBook 與 handy。當次 master 為 `b75d1c5788c1724dbc6b73be0e1db2a158f93f57`，九份檔案的 SHA-256 逐一符合下一節所列的永久連結與雜湊。[固定版本原碼](https://github.com/tardis-dev/tardis-node/tree/b75d1c5788c1724dbc6b73be0e1db2a158f93f57/src)

本次為 `../mappers/`、`../market_mapping.py` 和離線重播流程補註解。以 Binance 為例，成交依 `T` 定時並用 `m` 判斷主動方，bookTicker 優先取 `E`，缺少時取本機接收時間。深度快照與增量銜接後，才可由訂單簿產生一檔報價。衍生品欄位變更才輸出整列，未取得的值留空，OI 更新沿用已有行情時間。本地對缺口的重置、候選快照的緩存、跨批次成交去重和本機接收時間仍依既有重播規則。這次註解核對日期記於此處，報告的 `reviewed_on` 沿用上次映射規則核對日。

## 2026-11-26 副本去重與跨盤重播

此次重新解析 master 為 `b75d1c5788c1724dbc6b73be0e1db2a158f93f57`，逐檔核對以下原始碼。01 的副本去重 v2 比較原生事件連同發布封裝，02 的本地 mapper 繼續依原有欄位、空值、時間單位、輸出觸發與快照重置規則重播。Bybit `publicTrade` 取成員 `T` 作成交時間。不同外層 `ts` 在 01 均保留，02 對正規化成交欄位完全相同的副本只輸出首筆，接收時間沿用該筆本機時間。跨盤讀取由 `../../common/segments.py`、`../../common/raw_reader.py` 提供，版本及本地 SHA-256 在正規化報告中保存。

| 上游原始檔 | SHA-256 |
|---|---|
| [binance.ts](https://github.com/tardis-dev/tardis-node/blob/b75d1c5788c1724dbc6b73be0e1db2a158f93f57/src/mappers/binance.ts) | `819260e0bee154a61b8dcbfb448bfa65276c14db4b57999d69528ba7daa6bf9e` |
| [bybit.ts](https://github.com/tardis-dev/tardis-node/blob/b75d1c5788c1724dbc6b73be0e1db2a158f93f57/src/mappers/bybit.ts) | `1c2f4d1aace0bc22b4d5203031eb59c1d159596b269bbcf3eedc87ca0fa7617f` |
| [okex.ts](https://github.com/tardis-dev/tardis-node/blob/b75d1c5788c1724dbc6b73be0e1db2a158f93f57/src/mappers/okex.ts) | `89cca5ab9fb87fed5238a83fe0f7777678c26e424969813a6204a1ffbc6432d0` |
| [coinbase.ts](https://github.com/tardis-dev/tardis-node/blob/b75d1c5788c1724dbc6b73be0e1db2a158f93f57/src/mappers/coinbase.ts) | `a1ca942e3e1a50279f11221d931e14d412c234e3fc5c5b45d61698b790142edf` |
| [upbit.ts](https://github.com/tardis-dev/tardis-node/blob/b75d1c5788c1724dbc6b73be0e1db2a158f93f57/src/mappers/upbit.ts) | `42e41efa1a6a426d0974c5205d669d1b6a3f52f0f693e9bc89dc62424c2212ac` |
| [mapper.ts](https://github.com/tardis-dev/tardis-node/blob/b75d1c5788c1724dbc6b73be0e1db2a158f93f57/src/mappers/mapper.ts) | `15221302ca9a469b2c6aa8c3d51662dafb44c7644f452da340046eefb0559f62` |
| [booksnapshot.ts](https://github.com/tardis-dev/tardis-node/blob/b75d1c5788c1724dbc6b73be0e1db2a158f93f57/src/computable/booksnapshot.ts) | `ff176e69039a3c9d85de13973013a677e8e189fe892d4a07df341ed9d07770a1` |
| [orderbook.ts](https://github.com/tardis-dev/tardis-node/blob/b75d1c5788c1724dbc6b73be0e1db2a158f93f57/src/orderbook.ts) | `960febd312668d6a43ec38d95d2c15abb9bd374338dadf8dbaae8701bd29b576` |
| [handy.ts](https://github.com/tardis-dev/tardis-node/blob/b75d1c5788c1724dbc6b73be0e1db2a158f93f57/src/handy.ts) | `17c69e74ccdd15dc95495cab0c3dc50fa74b80c51837d84ada2017aadf855d4a` |

## 2026-11-26 並行重播、缺失與有界記憶體

本次重新解析 GitHub master 至 `b75d1c5788c1724dbc6b73be0e1db2a158f93f57`，下載五家 mapper、ticker helper、BookSnapshot、OrderBook 與 handy 共九檔，內容與上表永久連結及 SHA-256 逐檔相同。[固定原碼](https://github.com/tardis-dev/tardis-node/tree/b75d1c5788c1724dbc6b73be0e1db2a158f93f57/src)

本地 `replay_cli.py` 以交易所為程序邊界，`replay_input.py` 依提交序讀取封段並定位缺失，`normalization.py` 與 `replay_report.py` 分批提交索引及串流報告。完整輸入的價格、數量、事件與接收時間、空值、成交去重與報價變更觸發沿用各家 mapper。合併深度的 Binance 候選仍取請求開始時間以後的歷史，按原生 u 排序，同 u 沿用提交順序。環形磁碟索引保留同樣的 20,000 筆歷史與超限判定。缺少已提交原文時，本地另行記錄可定位的缺口並重新暖機簿與 ticker，保留跨缺口的成交索引。完整日、單邊窗、跨批次、缺失後恢復與並行輸出的固定案例在 `../tests/test_replay_options.py`。

## 2026-11-26 每日分檔與採集中重播

本次從 GitHub 重新解析 master 並下載 `b75d1c5788c1724dbc6b73be0e1db2a158f93f57` 的五個 mapper、狀態 helper、訂單簿、快照與時間 helper。九檔 SHA-256 均符合上表的永久連結及雜湊。`common/segments.py` 和 `common/raw_reader.py` 依原始提交序讀取已封段範圍。`normalization.py` 的 `--date` 使用 UTC 事件時間窗，從批次起點預熱。價格、數量、接收與事件時間、空值及輸出觸發沿用各交易所 mapper；跨日保留訂單簿、ticker 與去重狀態。固定資料驗證跨午夜 ticker 預熱、隔日接收的成交，以及與整批時間窗重播的 CSV 位元組一致性。採集中產物僅涵蓋報告所記錄的封段末序號。

## 2026-11-26 目錄重排核對

重新從 GitHub 讀取 master 的 commit `a6b0cfa0848fa2a8b0b46a10b25a1427ce944c73`。下列所有檔案與搬移前的工作區版本逐位元組相同。

| 上游原始檔 | SHA-256 |
|---|---|
| [binance.ts](https://github.com/tardis-dev/tardis-node/blob/a6b0cfa0848fa2a8b0b46a10b25a1427ce944c73/src/mappers/binance.ts) | `819260e0bee154a61b8dcbfb448bfa65276c14db4b57999d69528ba7daa6bf9e` |
| [bybit.ts](https://github.com/tardis-dev/tardis-node/blob/a6b0cfa0848fa2a8b0b46a10b25a1427ce944c73/src/mappers/bybit.ts) | `1c2f4d1aace0bc22b4d5203031eb59c1d159596b269bbcf3eedc87ca0fa7617f` |
| [okex.ts](https://github.com/tardis-dev/tardis-node/blob/a6b0cfa0848fa2a8b0b46a10b25a1427ce944c73/src/mappers/okex.ts) | `89cca5ab9fb87fed5238a83fe0f7777678c26e424969813a6204a1ffbc6432d0` |
| [coinbase.ts](https://github.com/tardis-dev/tardis-node/blob/a6b0cfa0848fa2a8b0b46a10b25a1427ce944c73/src/mappers/coinbase.ts) | `a1ca942e3e1a50279f11221d931e14d412c234e3fc5c5b45d61698b790142edf` |
| [upbit.ts](https://github.com/tardis-dev/tardis-node/blob/a6b0cfa0848fa2a8b0b46a10b25a1427ce944c73/src/mappers/upbit.ts) | `42e41efa1a6a426d0974c5205d669d1b6a3f52f0f693e9bc89dc62424c2212ac` |
| [mapper.ts](https://github.com/tardis-dev/tardis-node/blob/a6b0cfa0848fa2a8b0b46a10b25a1427ce944c73/src/mappers/mapper.ts) | `15221302ca9a469b2c6aa8c3d51662dafb44c7644f452da340046eefb0559f62` |
| [booksnapshot.ts](https://github.com/tardis-dev/tardis-node/blob/a6b0cfa0848fa2a8b0b46a10b25a1427ce944c73/src/computable/booksnapshot.ts) | `ff176e69039a3c9d85de13973013a677e8e189fe892d4a07df341ed9d07770a1` |
| [orderbook.ts](https://github.com/tardis-dev/tardis-node/blob/a6b0cfa0848fa2a8b0b46a10b25a1427ce944c73/src/orderbook.ts) | `960febd312668d6a43ec38d95d2c15abb9bd374338dadf8dbaae8701bd29b576` |
| [handy.ts](https://github.com/tardis-dev/tardis-node/blob/a6b0cfa0848fa2a8b0b46a10b25a1427ce944c73/src/handy.ts) | `17c69e74ccdd15dc95495cab0c3dc50fa74b80c51837d84ada2017aadf855d4a` |
| [LICENSE](https://github.com/tardis-dev/tardis-node/blob/a6b0cfa0848fa2a8b0b46a10b25a1427ce944c73/LICENSE) | `1f256ecad192880510e84ad60474eab7589218784b9a50bc7ceee34c2b91f1d5` |

五家 mapper 位於 `../mappers/`，統一由 `--exchange` 選擇。行情欄位、事件時間、接收時間、空值、輸出觸發、快照緩存與狀態重置依搬移前的規則。共用訊息分類及 raw 讀取移至 `../../common/`。版號和實作雜湊路徑由報告保存。

固定輸入下，五家共 19 份 CSV 的位元組、輸出行數、時間範圍和異常計數一致。五份對帳報告也逐位元組一致。本地的序號檢查、候選快照、輸出精度及來源差異如以下歷史紀錄。

## 2026-11-26 交易所採集模組拆分

此次再次核對上述固定 commit `a6b0cfa0848fa2a8b0b46a10b25a1427ce944c73` 的九個 TypeScript 檔案，SHA-256 均符合表中紀錄。原生訊息分類移至 `../../common/<交易所>.py`，採集和離線正規化共用同一份分類函式。此次搬移沿用原有欄位、原生時間、接收時間、空值及觸發條件，快照銜接與狀態重置仍由原有 mapper 處理。本地嚴格序號檢查及接收時間與 Tardis 的差異見下列紀錄。

## 歷史核對紀錄

## 五家交易所的離線正規化

2026-11-25（Asia/Shanghai）從 GitHub 解析 master 並讀取同一 commit 的原碼。固定版本為 `a6b0cfa0848fa2a8b0b46a10b25a1427ce944c73`。Binance 與先前保存的四個參考檔逐位元組相同。第三方 TypeScript 依原文保存。[上游目錄](https://github.com/tardis-dev/tardis-node/tree/a6b0cfa0848fa2a8b0b46a10b25a1427ce944c73/src/mappers) · [授權](LICENSE)

| 本地檔案 | GitHub | SHA-256 |
|---|---|---|
| [binance.ts](binance.ts) | [固定原碼](https://github.com/tardis-dev/tardis-node/blob/a6b0cfa0848fa2a8b0b46a10b25a1427ce944c73/src/mappers/binance.ts) | `819260e0bee154a61b8dcbfb448bfa65276c14db4b57999d69528ba7daa6bf9e` |
| [bybit.ts](bybit.ts) | [固定原碼](https://github.com/tardis-dev/tardis-node/blob/a6b0cfa0848fa2a8b0b46a10b25a1427ce944c73/src/mappers/bybit.ts) | `1c2f4d1aace0bc22b4d5203031eb59c1d159596b269bbcf3eedc87ca0fa7617f` |
| [okex.ts](okex.ts) | [固定原碼](https://github.com/tardis-dev/tardis-node/blob/a6b0cfa0848fa2a8b0b46a10b25a1427ce944c73/src/mappers/okex.ts) | `89cca5ab9fb87fed5238a83fe0f7777678c26e424969813a6204a1ffbc6432d0` |
| [coinbase.ts](coinbase.ts) | [固定原碼](https://github.com/tardis-dev/tardis-node/blob/a6b0cfa0848fa2a8b0b46a10b25a1427ce944c73/src/mappers/coinbase.ts) | `a1ca942e3e1a50279f11221d931e14d412c234e3fc5c5b45d61698b790142edf` |
| [upbit.ts](upbit.ts) | [固定原碼](https://github.com/tardis-dev/tardis-node/blob/a6b0cfa0848fa2a8b0b46a10b25a1427ce944c73/src/mappers/upbit.ts) | `42e41efa1a6a426d0974c5205d669d1b6a3f52f0f693e9bc89dc62424c2212ac` |
| [mapper.ts](mapper.ts) | [固定原碼](https://github.com/tardis-dev/tardis-node/blob/a6b0cfa0848fa2a8b0b46a10b25a1427ce944c73/src/mappers/mapper.ts) | `15221302ca9a469b2c6aa8c3d51662dafb44c7644f452da340046eefb0559f62` |
| [booksnapshot.ts](booksnapshot.ts) | [固定原碼](https://github.com/tardis-dev/tardis-node/blob/a6b0cfa0848fa2a8b0b46a10b25a1427ce944c73/src/computable/booksnapshot.ts) | `ff176e69039a3c9d85de13973013a677e8e189fe892d4a07df341ed9d07770a1` |
| [orderbook.ts](orderbook.ts) | [固定原碼](https://github.com/tardis-dev/tardis-node/blob/a6b0cfa0848fa2a8b0b46a10b25a1427ce944c73/src/orderbook.ts) | `960febd312668d6a43ec38d95d2c15abb9bd374338dadf8dbaae8701bd29b576` |
| [handy.ts](handy.ts) | [固定原碼](https://github.com/tardis-dev/tardis-node/blob/a6b0cfa0848fa2a8b0b46a10b25a1427ce944c73/src/handy.ts) | `17c69e74ccdd15dc95495cab0c3dc50fa74b80c51837d84ada2017aadf855d4a` |

| 第 02 階段入口 | 核對的來源、時間、方向與輸出條件 |
|---|---|
| `02_normalize_tardis_binance.py` | 現貨與 USD-M 沿用既有成交過濾、深度快照接合、原生 bookTicker 與 ticker／markPrice／OI 合併。下方歷史紀錄詳列本地對深度及成交的檢查。 |
| `02_normalize_tardis_bybit.py` | 使用當期 V5 分支。publicTrade 取 i/p/v/S/T。orderbook.50 取外層 ts 建簿。orderbook.1 的缺側在 delta 沿用、在 snapshot 清空。永續 tickers 合併非空值並保留最高已見事件時間。allLiquidation 取 p/v/T，Buy 持倉對應 sell 清算。 |
| `02_normalize_tardis_okx.py` | 目前 V5 的 books 更新以 ts 分檔，一檔原生行情來自 bbo-tbt。trades 取 tradeId/px/sz/side/ts，保留永續合約張數。永續以 tickers.last、markPx、oi、fundingRate、fundingTime、可選 nextFundingRate 更新狀態。 |
| `02_normalize_tardis_coinbase.py` | matches 僅取 match 並反轉 maker side，ticker 提供原生 BBO，缺側留白。ISO 時間保留至微秒。snapshot 與 ticker 時間缺失或早於 epoch 時用接收時間，l2update 時間無效時沿用同來源上次有效增量時間。 |
| `02_normalize_tardis_upbit.py` | 成交取 sequential_id、trade_price、trade_volume、ask_bid、trade_timestamp。每份 orderbook 依正價位重建完整快照，時間取 timestamp。與 handy.ts 相同，數值大於 10 的 15 次方視為微秒，其餘視為毫秒。 |

**本地差異與來源限制**

- 各入口以 supervisor 提交順序或舊格式的 seq 重播。local_timestamp 保留原始接收微秒。價格與數量使用 Decimal。時間窗只限制寫出的列。跨 run 丟棄簿與 ticker 狀態，並保留成交索引。
- Bybit、OKX、Coinbase 與 Upbit 的成交以市場、商品、原生 ID 及映射後的時間、價、量、方向去除相同列。同 ID 的映射欄位有差異時保留並計數。Binance 延用原規則按成交 ID 去重。
- quotes 對應深度一檔、間隔零的簿快照。絕對數量零刪檔，最佳價或量變更才輸出。原生 book_ticker 有獨立來源。OKX 檢查 prevSeqId 接合，維護重置扣回前序仍可套用，有缺口則等新快照。Bybit 不要求 u 逐一遞增。Bybit 和 Upbit 防止較晚抵達的舊深度訊息回滾已發布的報價。
- Coinbase 現有 level2_batch 為合批資料，沒有可靠連續序號。兩路各自從 snapshot 建簿，每商品保留最近活躍的最多三個來源。跨路按原生時間推進，同時間採同來源後續更新。合批邊界與來源選擇會影響 quotes 的列數。
- OKX 現有 trades 已聚合，上游當期預設選取 trades-all。採集未包含 index-tickers 或清算頻道，因此 swap 的 index_price 留空，沒有清算 CSV。books 是公開深度來源。特權來源的更新頻率可能不同。
- 裸 JSONL 的來源健康、靜默、衝突與缺口仍須核對。上游 commit 與實際使用的本地程式 SHA-256 均保存在每家的 normalization_report.json。測試見 [各交易所固定案例](../tests/test_normalize_markets.py) 及 [Binance 回歸](../tests/test_pipeline.py)。

### 重播驗證

以五家既有原生 channel 匯出的 `raw_message`、封裝欄位及 `capture_seq` 還原短測輸入，核對每家序號連續且總數等於原匯出報告。共重播 134,991 筆，建立 92 個 CSV、124,304 列。重播兩次逐檔位元組相同。Binance 的 32 個檔案另與拆分前的入口逐檔比對相同。28 組市場與資料類型的欄位名稱及順序與本地 Tardis 樣本相符。逐列內容仍須使用相同交易日與重疊時間窗對帳。

## 先前的 Binance 核對紀錄

核對日期：2026-11-24（Asia/Shanghai）。本次從 GitHub API 解析 master，並重新下載同一 commit 的四個原始檔。

固定 commit：`8b27eac3bc32a1007430b340983039d623c04dc4`。授權見 [LICENSE](LICENSE)。

每次修改正規化皆須重新讀取 GitHub，規則見 [../AGENTS.md](../../AGENTS.md)。離線重播不需要網路。

| 本地參考檔 | 固定 GitHub 原碼 | SHA-256 |
|---|---|---|
| [binance.ts](binance.ts) | [上游原碼](https://github.com/tardis-dev/tardis-node/blob/8b27eac3bc32a1007430b340983039d623c04dc4/src/mappers/binance.ts) | `819260e0bee154a61b8dcbfb448bfa65276c14db4b57999d69528ba7daa6bf9e` |
| [mapper.ts](mapper.ts) | [上游原碼](https://github.com/tardis-dev/tardis-node/blob/8b27eac3bc32a1007430b340983039d623c04dc4/src/mappers/mapper.ts) | `15221302ca9a469b2c6aa8c3d51662dafb44c7644f452da340046eefb0559f62` |
| [booksnapshot.ts](booksnapshot.ts) | [上游原碼](https://github.com/tardis-dev/tardis-node/blob/8b27eac3bc32a1007430b340983039d623c04dc4/src/computable/booksnapshot.ts) | `ff176e69039a3c9d85de13973013a677e8e189fe892d4a07df341ed9d07770a1` |
| [orderbook.ts](orderbook.ts) | [上游原碼](https://github.com/tardis-dev/tardis-node/blob/8b27eac3bc32a1007430b340983039d623c04dc4/src/orderbook.ts) | `960febd312668d6a43ec38d95d2c15abb9bd374338dadf8dbaae8701bd29b576` |

原始指定連結：[Binance mapper](https://github.com/tardis-dev/tardis-node/blob/master/src/mappers/binance.ts)、[ticker helper](https://github.com/tardis-dev/tardis-node/blob/master/src/mappers/mapper.ts)。

## 本次逐項比對

與先前本地參考版本比較：binance.ts 的差異是 getFilters 的空陣列預設值及 index symbol 轉換；mapper.ts 新增篩選器介面說明。成交、清算、bookTicker、深度緩存與 ticker 狀態方法的映射行為未變。

| 項目 | 上游對應位置 | 本地核對結果 |
|---|---|---|
| trades | BinanceTradesMapper.map | t/p/q/T、m 方向與 INSURANCE_FUND/ADL/NA 過濾相同；本地另外以市場／商品／ID 去重。 |
| book_ticker | BinanceBookTickerMapper.map | a/A/b/B 映射相同；E 缺失時沿用接收時間。 |
| liquidations | BinanceLiquidationsMapper.map | 僅 FILLED；使用 p/z/S/T，id 留空。 |
| derivative_ticker | BinanceFuturesDerivativeTickerMapper.map、PendingDerivativeTickerInfo | c、p/i/r/T、openInterest 合併；值改變才輸出；OI 不改事件時間；時間不倒退；未知欄位保持空值。 |
| 初始 depth | BinanceBookChangeMapper.map、BinanceFuturesBookChangeMapper.mapBookDepthUpdate | 緩存先於快照的 depth，按序號銜接並以絕對數量套用，零數量刪檔；期貨亦接受 pu 直接銜接快照序號。 |
| 快照時間 | BinanceBookChangeMapper.map | 緩存套用後的快照列仍採 snapshot.T，沒有 T 則採快照接收時間；不是改用最後緩存 depth.E。 |
| quotes | BookSnapshotComputable：depth=1、interval=0；OrderBook.update | 以最佳買賣價／量變更觸發一檔輸出。此處核對的是公開計算邏輯，未取得 Tardis 私有 CSV 生產管線，不能據此宣稱每列完全相同。 |

## 有意保留的差異與邊界

- 本地更新序號會持續推進並檢查每一筆 U/u 或 pu/u；遇缺口停止 quotes。上游這兩個 mapper 的 lastUpdateId 主要作快照邊界與首筆檢查，沒有與本地相同的逐筆缺口閘門。
- 上游在同一 mapper 狀態處理快照後忽略額外快照；本地允許同 session 的定期 generation 換代，候選快照接合成功才取代有效舊簿。
- 上游可先產生 snapshot book_change，歷史重播亦可容忍首筆無重疊；本地要求快照接合完成，並拒絕未知覆蓋、空邊或交叉盤，不為取得更多列而放寬檢查。
- 上游初始 CircularBuffer 容量為 2000；本地離線容量為 20000，超限會記錄錯誤並停止該候選簿，避免靜默丟棄。採集端不緩存或建立訂單簿。
- 上游使用 JavaScript Number；本地保留 Decimal，且 JSON 浮點字面值直接解析為 Decimal，避免先經二進位浮點失真。
- 本地採用 capture.time_unit（spot WS 微秒、futures WS／REST 毫秒）明確換算 UTC epoch 微秒；funding_timestamp 的 T 為毫秒。上游使用自己的日期 helper；接收時間來自各自採集端，不能逐列相等。
- 本地以原始連線／REST 錯誤事件重置相應狀態，並在跨 run 時重置；這些事件來自本地採集封裝，不是上游兩份 mapper 的輸入格式。
- 目前只涵蓋 Binance spot 及 USD-M 的既定來源；不宣稱涵蓋上游的 COIN-M、額外 indexPrice 來源或所有歷史市場分支。

## 本次程式調整

- Side、Book、BookEngine 及 BookError 由 common.py 移入 02_normalize_tardis.py；01_collect 與 Binance collector 不再建立或呼叫訂單簿。
- 採集端只保存原文、觀察更新序號、排程初始／定期／缺口快照；status 不再把採集健康描述為 book_synced。
- 正規化報告保存上游 commit／原碼雜湊及本地實作雜湊；本次保留已有嚴格 quotes 輸出規則。
- 回歸驗證包含原始重複／缺口／交叉價位完整保存、定期快照、離線重建／停止／恢復、快照時間、ticker 時間與空值、精確數值，以及完整八商品市場管線。

## Supervisor 合併封裝第三版（2026-11-24 再核對）

本次重新取得上述四個原始檔並閱讀快照、狀態與時間實作；四個 SHA-256 與上一個固定版本相同。第三版 JSONL 只保留整合事件，以邏輯 session 取代副本 session，原接收 session 留在 source_session。第 02 階段依 request_started_us 從有界深度歷史建立快照候選，不依賴 worker 的 snapshot_begin 或斷線控制事件。候選緩存按原生 u 排序，正常事件仍按提交 seq 重播；較晚到達的缺口事件不會回溯改寫已輸出 quotes，缺口後由新快照重新建立可信狀態。這是本地可靠採集封裝的適配，不是上游私有 CSV 管線。第 01 階段依然不建立 L2。

## 可靠性修復再核對（2026-11-24）

本次再次透過 GitHub API 解析 master，下載並閱讀同一 commit `8b27eac3bc32a1007430b340983039d623c04dc4` 的四份原碼；SHA-256 全部與上表相同。修復僅新增差異分類 metadata、第三版 gzip 讀取及持久化／交付機制，不改變原文、原生事件身分、價格／數量、E／T 單位、local_timestamp、空值、提交順序或第 02 階段快照／ticker 狀態規則。所有不同原文仍保留；分類不作行情語義去重。

驗證包含既有五類 Binance 映射、完整八商品市場管線、封存壓縮前後序號與 CSV 位元組一致、CSV 游標提交前崩潰恢復、歷史索引遲到重送與序號鏈查詢。前述與上游的嚴格缺口、候選快照及 Decimal 差異繼續保留，不宣稱與 Tardis 接收時間或逐列內容相同。
