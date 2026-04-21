import logging
from datetime import datetime, timedelta
from sqlalchemy import select, and_, delete
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from app.models.database import TaskRecord, OutboxMessage
from app.core.fsm import TaskStatus
from app.services.ingest_worker import IngestWorker

class SystemScheduler:
    """
    系統的排程與自癒機制。
 
    這個 Scheduler 負責兩件事：
    1. 定時觸發新聞抓取任務，讓系統可以不需要人工介入就定期產出摘要
    2. 定期掃描卡住的任務（Stuck Tasks），做到自我修復，
       避免因為某個 Worker 當機或訊息遺失而讓任務永遠停在中間狀態
    3. 定期清理 Outbox Table，防止已處理的舊紀錄長期累積佔用資料庫空間       
    """

    def __init__(self, db_factory, ingest_service: IngestWorker):
        self.scheduler = AsyncIOScheduler()
        self.db_factory = db_factory
        self.ingest_service = ingest_service

    def start(self):
        """
        註冊所有定時任務並啟動 Scheduler。
 
        這裡用 APScheduler 的 cron 和 interval 兩種模式：
        - cron：指定精確的執行時間點，適合每天固定時間觸發的任務
        - interval：固定間隔執行，適合需要持續監控的任務
        """
        # 每天早上 08:00 自動觸發科技新聞的抓取流程
        self.scheduler.add_job(
            self._daily_news_job,
            'cron',
            hour=8, minute=0,
            args=["科技"],
            name="Daily_Tech_News"
        )

        # --- 定期狀態掃描  ---
        # 每 10 分鐘檢查是否有卡住的任務（Stuck Tasks），做為系統的自癒機制
        self.scheduler.add_job(
            self.scan_stuck_tasks,
            'interval',
            minutes=10,
            name="System_Self_Healing"
        )

        # --- 定期資料清理 (Retention Policy) ---
        # 每天凌晨 03:00 清理已處理且過期的 Outbox 紀錄，防止資料庫膨脹
        self.scheduler.add_job(
            self.cleanup_old_outbox,
            'cron',
            hour=3, minute=0,
            name="Database_Cleanup"
        )
        
        self.scheduler.start()
        logging.info("--- [Scheduler] 已啟動：定時觸發與自癒掃描、以及資料清理任務 ---")

    async def _daily_news_job(self, topic: str):
        """定時任務的實際執行邏輯：呼叫 IngestWorker 建立新的抓取任務"""        
        logging.info(f"--- Scheduler 觸發定時任務: {topic} ---")
        # 呼叫現有的 Ingest 服務，這會執行 BEGIN TRANSACTION -> Insert Outbox
        await self.ingest_service.start_new_ingestion(topic=topic)

    async def scan_stuck_tasks(self):
        """
        掃描卡住的任務，找出狀態停留在處理中超過 30 分鐘的任務。
 
        「卡住」的定義：FSM 狀態還是 PROCESSING，但 updated_at 超過 30 分鐘沒有更新。
        這通常代表 Worker 在處理中途崩潰，或是訊息在 MQ 中遺失。
        找到之後交給 DLQ Handler 決定要補發、修復還是直接標記失敗。
        """
        logging.info("--- 開始執行週期性狀態掃描 ---")
        async with self.db_factory() as session:
            # 定義「卡住」：狀態為 PROCESSING 且超過 30 分鐘未更新
            timeout_threshold = datetime.utcnow() - timedelta(minutes=30)
            
            stmt = select(TaskRecord).where(
                and_(
                    TaskRecord.status != TaskStatus.COMPLETED,
                    TaskRecord.status != TaskStatus.FAILED,
                    TaskRecord.updated_at < timeout_threshold
                )
            )
            result = await session.execute(stmt)
            stuck_tasks = result.scalars().all()

            for task in stuck_tasks:
                logging.warning(f"--- 偵測到異常任務: {task.task_id}，準備轉交 DLQ Handler ---")
                # Re-Trigger 或通知 Ops
                # 模擬交給 DLQ Handler 決策
                await self._notify_dlq_handler(task.task_id)

    async def cleanup_old_outbox(self):
        """
        定期清理 Outbox Table 中已處理且超過 7 天的舊紀錄。
 
        Outbox 的 payload 欄位存的是完整的事件內容，資料量不小，
        如果只靠 processed=True 的標記但不實際刪除，
        資料表會持續膨脹，最終影響 Relay Service 的查詢效能。
 
        清理條件是兩個：processed=True 且 created_at 超過 7 天，
        兩者都滿足才刪，避免誤刪還在等待處理的訊息。
        時間基準統一用 UTC，確保跨時區部署時行為一致。
        """
        logging.info("--- [Cleanup] 開始執行 Outbox 資料清理 ---")
        retention_days = 7
        # 使用 UTC 時間確保伺服器時區一致
        threshold_date = datetime.utcnow() - timedelta(days=retention_days)

        async with self.db_factory() as session:
            async with session.begin():
                # 執行批量刪除
                stmt = delete(OutboxMessage).where(
                    and_(
                        OutboxMessage.processed == True,
                        OutboxMessage.created_at < threshold_date
                    )
                )
                result = await session.execute(stmt)
                logging.info(f"--- [Cleanup] 成功刪除 {result.rowcount} 筆舊的已處理訊息 ---")

    async def _notify_dlq_handler(self, task_id: str):
        """
        對卡住任務的介入處理。
 
        實際的處置策略可以根據需求決定：
        - 補發一個新的事件到 Outbox 讓任務重新跑一次
        - 直接把 FSM 標記為 FAILED 並送進 DLQ
        - 觸發告警，讓人工決策
 
        這裡先用 logging 模擬，讓整體架構保持可擴充性。
        """
        logging.info(f"--- [C Path] DLQ Handler 介入修復任務: {task_id} ---")
        # 實際操作可能是補發事件到 Outbox 或標記為 FAILED