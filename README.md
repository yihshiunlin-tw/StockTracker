# StockTracker

零第三方 Python 套件相依的美股葛蘭碧八大法則（Granville's 8 Rules）追蹤系統，透過 `uvx yfmcp@latest` 呼叫 Yahoo Finance MCP 取得即時報價、歷史日線、估值與分析師目標價。

## 功能特色

1. **`portfolio.json`（預設追蹤 16 檔美股）**
   - **ETF（MA200）**：`VOO`, `VT`, `GRID`, `PPH`, `XLP`
   - **主題 ETF（MA50）**：`KOID`
   - **個股（MA50）**：`AVGO`, `NVDA`, `TSM`, `AMZN`, `GOOG`, `ANT`, `HONA`, `IONQ`, `NOW`, `MU`
   - **葛蘭碧規則預設**：開啟 `B1–B4, S1, S2, S4`，**`S3` 預設關閉**，預設為**標準降噪模式（`standard`）**。

2. **`granville_scanner.py`（每日盤後掃描腳本）**
   - 支援新股（如 `ANT`）資料不足時的 **Warmup 資料累積進度顯示**，不誤觸訊號。
   - 內建 **休市防重複推播**（透過 `.scanner_state.json` 記錄最新交易日與已推播指紋）。
   - 預留 **Webhook 推播**（支援 `generic` JSON、`discord`、`slack`、`telegram`；可寫入 `portfolio.json` 或設定環境變數 `STOCKTRACKER_WEBHOOK_URL`）。

3. **`server.py` + `web/index.html`（本機互動式 Web App）**
   - 單一指令啟動並自動開啟瀏覽器：`python3 server.py --open`
   - **左側投資組合＋通知規則抽屜**：依分類顯示追蹤標的、新增/移除標的、即時開關 B1–B4/S1–S4、切換降噪模式與設定 Webhook，所有改動**即時同步寫回 `portfolio.json`**。
   - **頂部任意美股查詢**：可搜尋並查看任意美股即時報價、一鍵加入投資組合。
   - **右側互動分析儀表板**：
     - K 線 / 收盤線切換、滾輪縮放與拖曳平移、十字線讀數
     - MA20 / MA50 / MA200 均線疊加、成交量與 20 日均量
     - 乖離率（BIAS）/ RSI(14) / MACD(12, 26, 9) 副圖切換
     - 近四季本益比（Trailing P/E）與前瞻本益比（Forward P/E）
     - 分析師高 / 中 / 低目標價與現價相對區間視覺條
     - 葛蘭碧買賣點標記與 **20/60 日雙視窗回測（含賣出避險勝率、盈虧比 Profit Factor 與賺賠比）**
   - **四項可獨立開關的科技股強化濾網（即時寫回 `portfolio.json`）**：
     1. **波動率自適應乖離（Z-Score）**：以近 60 日乖離標準差（$\pm 2\sigma$）取代固定百分比，適應高波動科技股。
     2. **MA200 大趨勢濾網**：MA50 標的順勢買點（B2/B3）需處於 MA200 多頭格局，避免長空頭接刀。
     3. **量能＋RSI/MACD 動能確認**：B1/S1 突破跌破需帶量確認，S4 正乖離賣點需等高檔 RSI/MACD 轉弱再觸發。
     4. **盈虧比＋20/60 日雙視窗回測**：可開關展開 Profit Factor、均賺÷均賠與 60 交易日波段績效面板。

## 環境需求

- Python 3.10+（**零第三方 Python 套件安裝需求**，僅使用標準函式庫）
- [`uv`](https://docs.astral.sh/uv/)（提供 `uvx` 指令以執行 `uvx yfmcp@latest`）

## 快速開始

### 1. 啟動本機 Web App

```bash
python3 server.py --open
```

預設監聽 `http://127.0.0.1:8765`（可使用 `--port 9000` 指定連接埠）。

### 2. 執行每日盤後掃描

```bash
# 標準盤後掃描（若設定 Webhook 會自動推播，並啟用休市防重複保護）
python3 granville_scanner.py

# 乾跑預覽（不推播、不更新狀態檔）
python3 granville_scanner.py --dry-run

# 僅掃描指定標的
python3 granville_scanner.py --symbols NVDA,VOO,ANT --dry-run

# 強制測試推播（略過休市防重複檢查）
STOCKTRACKER_WEBHOOK_URL="https://your-webhook-url" python3 granville_scanner.py --force
```

### 3. 設定每日排程（cron 範例，台灣時間週二至週六 06:30 美股盤後）

```cron
30 6 * * 2-6 cd /home/yihshiunlin/Antigravity/Projects/StockTracker && /usr/bin/python3 granville_scanner.py >> scanner.log 2>&1
```

## 檔案結構

```text
StockTracker/
├── portfolio.json         # 16 檔美股組合、葛蘭碧規則、降噪與通知設定（與 Web UI 雙向同步）
├── stocktracker_core.py   # 共用核心：YFMCPClient、技術指標、葛蘭碧引擎與 20 日回測
├── granville_scanner.py   # 每日盤後掃描與防重複 Webhook 推播腳本
├── server.py              # 本機 Web App HTTP 伺服器與 REST API
├── web/
│   └── index.html         # 零外部依賴互動式暗色金融儀表板
└── README.md
```
