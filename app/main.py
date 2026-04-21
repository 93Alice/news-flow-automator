import asyncio
import logging
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker

from app.config import settings
from app.models.database import Base
from app.core.redis_bus import RedisEventBus
from app.core.relay import EventRelay
from app.services.ingest_worker import IngestWorker
from app.services.ai_worker import AISummaryWorker
from app.services.notification_worker import NotificationWorker
from app.services.scheduler import SystemScheduler

# --- 基礎設施初始化 ---
 
# 建立異步資料庫引擎，pool_pre_ping=True 會在每次使用連線前先 ping 確認連線是否還活著，
# 避免因為連線池裡的連線已斷開而導致操作失敗
engine = create_async_engine(settings.DATABASE_URL, pool_pre_ping=True)
# Session Factory 採用 Factory Pattern，讓每個 Worker 可以獨立地建立和管理自己的 DB Session，
# expire_on_commit=False 避免 commit 後物件屬性失效，在異步環境下特別重要
async_session_factory = sessionmaker(
    engine, expire_on_commit=False, class_=AsyncSession
)

# Event Bus：所有 Worker 和 Relay 共用同一個 Redis 連線實例
bus = RedisEventBus()

async def init_db():
    """
    在系統啟動時確保所有資料庫表都已建立。
 
    這裡用 create_all 而不是手動寫 migration，
    適合開發和測試環境快速啟動；正式環境建議搭配 Alembic 做版本控制。
    需要建立的表包含：TaskRecord（FSM 狀態）、OutboxMessage（Outbox）、IdempotencyLog（冪等性日誌）
    """
    logging.info("Initializing database schema...")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    logging.info("Database tables initialized successfully.")

async def start_relay():
    """
    啟動 Relay Service，持續監控 Outbox Table 並把訊息搬運到 Redis Streams。
 
    這是 Transactional Outbox Pattern 的核心元件，
    負責將事務中暫存於資料庫的事件可靠地搬運至 Redis Streams
    """
    relay = EventRelay(db_factory=async_session_factory, event_bus=bus)
    await relay.run()

async def start_worker():
    """
    啟動 Worker Cluster，訂閱各自的 Topic 並持續消費事件。
 
    三個 Worker 各自負責 Pipeline 的一個階段：
    - IngestWorker：抓取 RSS 原始資料
    - AISummaryWorker：呼叫 Gemini API 生成摘要
    - NotificationWorker：透過 LINE API 推播結果
 
    用 asyncio.gather 讓三個訂閱迴圈並發執行，互不阻塞。
    """
    
    # [Worker 1] Ingest Worker (處理 RSS 抓取與過濾)
    ingest_worker = IngestWorker(
        event_bus=bus, 
        db_session_factory=async_session_factory, 
        consumer_group="ingest-group"
    )
    
    # [Worker 2] AI Worker (處理 Gemini 摘要生成)
    ai_worker = AISummaryWorker(
        event_bus=bus,
        db_session_factory=async_session_factory,
        consumer_group="ai-group"
    )

    # [Worker 3] Notification Worker (處理 LINE 推播)
    notification_worker = NotificationWorker(
        event_bus=bus,
        db_session_factory=async_session_factory,
        consumer_group="notify-group"
    )

    # 每個 Worker 訂閱自己對應的 Topic，讓事件流在 Pipeline 各階段之間流動
    await asyncio.gather(
        bus.subscribe("MAIN_TOPIC", "ingest-group", ingest_worker.handle_message),
        bus.subscribe("AI_TOPIC", "ai-group", ai_worker.handle_message),
        bus.subscribe("NOTIFY_TOPIC", "notify-group", notification_worker.handle_message)
    )

async def start_scheduler():
    """
    啟動 Scheduler，負責定時觸發任務和週期性的自癒掃描。
 
    這裡建立一個獨立的 IngestWorker 實例給 Scheduler 使用，
    和 Worker Cluster 的那個實例分開，避免 Scheduler 觸發的任務影響到正常的消費流程。
    最後用 while True + asyncio.sleep 讓協程持續存活，讓 Scheduler 在背景跑。
    """
    
    # 建立一個 IngestWorker 實例供 Scheduler 呼叫 start_new_ingestion 
    ingest_service = IngestWorker(bus, async_session_factory, "ingest-group")
    
    # 初始化排程器
    scheduler = SystemScheduler(
        db_factory=async_session_factory, 
        ingest_service=ingest_service
    )
    
    # 啟動排程 (內含每日觸發與異常掃描)
    scheduler.start()
    
    # 讓排程器在背景持續運行
    while True:
        await asyncio.sleep(3600)

async def main():
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(levelname)s - %(message)s'
    )
    
    # 確保資料庫 Schema 已就緒，後續的 Worker 才能正常存取
    await init_db()
    
    # 啟動所有組件
    # (Relay Service + Worker Cluster + Scheduler)
    # Traffic Control 與 Event Infrastructure 的協作
    logging.info("--- [System] Starting all components per Architecture Design ---")
    
    try:
        # 三個元件並發啟動：
        # - Relay 負責搬運 Outbox 的訊息
        # - Worker Cluster 負責消費和處理事件
        # - Scheduler 負責定時觸發和自癒
        # 任何一個拋出未捕捉的例外都會讓 gather 終止，觸發最外層的 critical log        
        await asyncio.gather(
            start_relay(),
            start_worker(),
            start_scheduler(),
        )
    except Exception as e:
        logging.critical(f"System crashed due to core execution error: {e}")
        raise

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("System shut down by user.")