# 新聞摘要推播系統

一個自動化的新聞摘要系統。系統會定時抓取 Google News RSS，透過 Gemini API 生成繁體中文摘要，最後推播至 LINE。各元件之間透過 Redis Streams 傳遞訊息、以資料庫作為可靠的中繼緩衝，讓每個處理階段都能獨立運作與重試。

---

## 系統架構

```
Scheduler / API
      │
      ▼
 Outbox Table  ──►  Relay Service  ──►  Redis Streams
                                              │
                          ┌───────────────────┼───────────────────┐
                          ▼                   ▼                   ▼
                   IngestWorker         AISummaryWorker   NotificationWorker
                   (MAIN_TOPIC)          (AI_TOPIC)        (NOTIFY_TOPIC)
                          │                   │
                          └──► Outbox ────────┘
```

整個系統採用 **Transactional Outbox Pattern**：資料庫狀態更新與下一步的訊息發送，被綁定在同一個 Transaction 內完成。Relay Service 再負責把訊息從資料庫搬到 Redis Streams，確保即使系統在中途崩潰，重啟後訊息也不會憑空消失。

---

## 核心設計

**Transactional Outbox**：Worker 完成處理後，把下一個階段要觸發的訊息寫進 Outbox Table（與 FSM 狀態更新在同一個 Transaction），再由 Relay Service 把訊息搬到 Redis Streams。即使搬運途中系統崩潰，重啟後仍可從 Outbox 找到還沒送出的訊息繼續處理。

**避免重複執行**：每個事件被成功處理後，會在 IdempotencyLog 留下 `{consumer_group}:{event_id}` 的紀錄。Worker 在處理前會先查詢這張表，確保同一個事件不會被重複執行。

**錯誤分類**：

- `TransientError`（暫時性）：網路逾時、API 限流（429）、伺服器不穩（5xx）→ 寫入多層級 Retry Topic，最多重試 3 次
- `PermanentError`（永久性）：參數錯誤、Token 失效、格式不合法 → 直接送進 Dead Letter Queue

---

## 專案結構

```
app/
├── config.py
├── main.py
│
├── core/
│   ├── base_worker.py
│   ├── event_bus.py
│   ├── redis_bus.py
│   ├── relay.py
│   ├── fsm.py
│   └── exceptions.py
│
├── models/
│   └── database.py
│
├── schemas/
│   └── events.py
│
└── services/
    ├── ingest_worker.py
    ├── ai_worker.py
    ├── notification_worker.py
    └── scheduler.py
```

---

## 安裝與啟動

**1. 安裝套件**

```bash
pip install -r requirements.txt
```

**2. 設定環境變數**

```env
# .env
DATABASE_URL=postgresql+asyncpg://user:password@localhost:5432/news_db
REDIS_URL=redis://localhost:6379

GEMINI_API_KEY=your_gemini_api_key

LINE_CHANNEL_ACCESS_TOKEN=your_line_channel_access_token
LINE_TARGET_ID=your_line_user_or_group_id
```

**3. 啟動系統**

```bash
python -m app.main
```

---

## Pipeline 流程

```
1. Scheduler 在每天 08:00 觸發

2. IngestWorker 訂閱 MAIN_TOPIC
   ├── 以關鍵字組成 Google News RSS URL 並抓取資料
   ├── 解析 XML，取出前 5 筆新聞的標題與連結
   └── 成功後把 RAW_DATA_FETCHED 事件寫進 Outbox → Relay 搬到 AI_TOPIC

3. AISummaryWorker 訂閱 AI_TOPIC
   ├── 把原始新聞內容組成 Prompt 送給 Gemini API
   ├── 取得繁體中文條列式摘要
   └── 成功後把 NOTIFICATION_REQUESTED 事件寫進 Outbox → Relay 搬到 NOTIFY_TOPIC

4. NotificationWorker 訂閱 NOTIFY_TOPIC
   ├── 組合 LINE Messaging API 的請求格式
   └── 透過 Push API 把摘要推播給指定的 LINE 使用者或群組
```

---

## Outbox 定期清理

為了避免 Outbox Table 無限膨脹，Scheduler 每天凌晨 03:00 會自動刪除已處理（`processed=True`）且超過 7 天的紀錄。清理時用 UTC 時間做基準，確保跨時區部署時行為一致。

---

## 資料庫 Schema

| 資料表             | 用途                                               |
| ------------------ | -------------------------------------------------- |
| `tasks`            | 記錄每個任務目前的 FSM 狀態與最後更新時間          |
| `outbox`           | Transactional Outbox，暫存待發送的事件             |
| `idempotency_logs` | 記錄已成功處理的事件，確保同一筆訊息不會被重複執行 |
