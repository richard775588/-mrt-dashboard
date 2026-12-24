# 🚇 台北城市移動行為分析儀表板

整合捷運客流 × YouBike 即時 × 天氣 × 空氣品質的城市脈動分析平台。

## 🏗️ 架構

```
mrt_dashboard/
├── app.py                  ← Streamlit 主程式（前端 + 路由）
├── etl/
│   ├── pipeline.py         ← ETL Pipeline（抓資料 + 解析 + 寫入 DB）
│   ├── scheduler.py        ← 背景排程（每5分鐘自動刷新，每個行程只啟動一次）
│   └── transit.py          ← 出行建議用的純函式（距離、公車站、月增率）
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

API 連不上時不會讓頁面掛掉：保留上一次成功抓到的資料；只有在資料表還是空的時候才會填入示範資料，
並在側邊欄標示「示範資料」或「顯示上次資料」。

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
