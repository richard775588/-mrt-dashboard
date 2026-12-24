# 🚇 台北城市移動行為分析儀表板

整合捷運客流 × YouBike 即時 × 天氣 × 空氣品質的城市脈動分析平台。

## 🏗️ 架構

```
mrt_dashboard/
├── app.py                  ← Streamlit 主程式（前端 + 路由）
├── etl/
│   ├── pipeline.py         ← ETL Pipeline（抓資料 + 解析 + 寫入 DB）
│   ├── scheduler.py        ← 背景排程（每5分鐘自動刷新，每個行程只啟動一次）
│   ├── transit.py          ← 出行建議用的純函式（距離、公車站、AQI 測站、月增率）
│   └── text.py             ← 外部文字的清理與跳脫（HTML / Markdown）
├── tests/                  ← pytest 測試（使用 fixtures，離線可跑）
├── data/
│   └── dashboard.db        ← SQLite 資料庫（自動建立）
├── .streamlit/
│   └── config.toml         ← 深色主題設定
├── requirements.txt
└── requirements-dev.txt    ← 測試用（pytest）
```

## 📊 資料來源

| 資料 | 來源 | 更新頻率 |
|------|------|---------|
| 捷運月旅次 | 示範用模擬資料（依已知型態產生，尚未串接真實開放資料） | 每月 |
| YouBike 即時 | YouBike 2.0 API | 每5分鐘 |
| 氣象資料 | Open-Meteo (免費) | 每5分鐘 |
| AQI 空品 | 環境部開放 API（需 `MOENV_API_KEY`） | 每5分鐘 |

所有時間一律以台北時間（UTC+8）記錄，與主機時區無關。

### 示範資料與非即時資料一律標示

原則：**程式產生的數字絕不會被當成真實資料顯示或標註來源。**

- 捷運旅次全部是程式產生的示範資料。KPI 卡、每一張相關圖表的標題、頁籤上方、側邊欄與頁尾都會標示「示範資料」。
- YouBike / 天氣 / AQI 每次抓取都會記錄來源狀態（`etl_status` 資料表）：
  - 即時：最近 15 分鐘內成功抓到的真實資料，不加標示。
  - 非即時：API 連不上或資料超過 15 分鐘，保留上一次成功的真實資料，並在數字旁標示「非即時，MM/DD HH:MM 的資料」。
  - 示範資料：API 連不上而且資料表是空的，才會填入示範資料，並在數字旁標示「示範資料」。
- 來源不明的資料一律視為示範資料。從舊版（`main`）升級時，舊資料庫裡無法分辨真假的 YouBike / 天氣 / AQI
  資料會被清掉一次並重新抓取（這三張表只存短期資料）。
- 頁首顯示的是各來源的**資料時間**，不是頁面產生的時間。
- 欄位缺漏、數值不合理或筆數突然不到上次一半的回應會被當成失敗，不會覆蓋上一次的好資料。
- 啟動時若上次更新已超過 10 分鐘會立即重新抓取；「更新所有資料」按鈕 1 分鐘內只會執行一次。

### 隱私

使用「取得我的位置」時，四捨五入後的座標會傳給 Open-Meteo（天氣）與 TDX（附近公車站），輸入的目的地文字會傳給
OpenStreetMap Nominatim（地址查詢）。位置不會寫入資料庫。

### AQI API 金鑰

AQI 需要環境部開放資料平台的 API 金鑰（[免費申請](https://data.moenv.gov.tw/)），以環境變數提供，
**不要寫進程式碼或 commit**：

```bash
export MOENV_API_KEY=你的金鑰        # Windows PowerShell: $env:MOENV_API_KEY = "你的金鑰"
```

Streamlit Cloud 請在 App settings → Secrets 加上 `MOENV_API_KEY = "你的金鑰"`。
沒有設定時 AQI 會顯示示範資料。

## 🚀 本機執行

```bash
# 1. 安裝套件
pip install -r requirements.txt

# 2. 啟動
streamlit run app.py
```

## 🧪 測試

```bash
pip install -r requirements-dev.txt
pytest
```

測試不會連線到任何外部服務：API 回應使用 `tests/fixtures/` 內存好的範例，資料庫使用暫存檔。

## ☁️ 部署到 Streamlit Cloud（免費）

1. 將此資料夾推上 GitHub（公開 repo）
2. 前往 [share.streamlit.io](https://share.streamlit.io)
3. 點 **New app** → 選你的 repo → Main file: `app.py`
4. 點 **Deploy** → 約 2 分鐘後取得公開 URL ✅

> ⚠️ SQLite DB（`data/*.db`）已列在 `.gitignore`，會在雲端自動建立。
> `.env`、`.streamlit/secrets.toml`、`.claude/` 等本機設定與金鑰也已忽略，請勿 commit。

## 🎯 功能亮點

- **5個分析頁籤**：客流趨勢、YouBike地圖、天氣關聯、空品分析、綜合趨勢
- **即時KPI**：旅次、YouBike可借率、氣溫、AQI
- **COVID-19 影響視覺化**：2021-2022 客流下降清晰可見
- **多維交叉分析**：捷運 × YouBike 跨運具分析
- **自動資料刷新**：每5分鐘 background scheduler
# -mrt-dashboard
