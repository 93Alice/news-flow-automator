import asyncio
import logging
import json
from sqlalchemy import select, update
from app.models.database import OutboxMessage

class EventRelay:
    """
    Transactional Outbox Pattern 的搬運工。
 
    這個設計解決了一個分散式系統的經典問題：
    「如何保證資料庫更新和事件發送是原子的？」
 
    做法是先把事件寫進資料庫的 Outbox Table（與業務資料在同一個 Transaction），
    再由這個 Relay Service 非同步地把訊息搬到 Redis Streams。
    這樣即使發送途中系統崩潰，重啟後 Relay 仍然可以從 Outbox 找到未發送的訊息重新發送，
    達到 At-Least-Once 的可靠性保證。
    """

    def __init__(self, db_factory, event_bus):
        self.db_factory = db_factory
        self.bus = event_bus
        self.is_running = True

    async def run(self):
        """持續輪詢 Outbox Table，有未處理的訊息就搬運到 Message Queue"""        
        logging.info("Relay Service started: Monitoring Outbox Table...")
        while self.is_running:
            try:
                await self.process_outbox()
            except Exception as e:
                logging.error(f"Relay critical error: {e}")
            
            # 控制輪詢頻率，避免對 DB 造成太大的查詢壓力
            await asyncio.sleep(0.5)

    async def process_outbox(self):
        """
        從 Outbox Table 撈出未發送的訊息，推送到 Redis 後再標記為已處理。
 
        每次最多撈 50 筆，是為了在吞吐量和單次處理時間之間取得平衡。
        如果推送到 Redis 失敗，不會標記 processed=True，
        讓下一次輪詢可以自動重試，確保訊息不會漏掉。
        """
        async with self.db_factory() as session:
            # 只抓取未發送的訊息
            stmt = select(OutboxMessage).where(OutboxMessage.processed == False).limit(50)
            result = await session.execute(stmt)
            messages = result.scalars().all()

            if not messages:
                return

            for msg in messages:
                try:
                    # 推送到 Redis Streams
                    # 帶上 partition_key 發送，確保相同任務的事件能維持處理順序
                    await self.bus.publish_raw(
                        topic=msg.topic,
                        payload=msg.payload,
                        partition_key=msg.partition_key
                    )
                    
                    # 發送成功後才標記為已處理
                    msg.processed = True
                    logging.info(f"Relay success: Event {msg.id} published to {msg.topic}")
                
                except Exception as e:
                    logging.error(f"Failed to relay event {msg.id}: {e}")
                    # 這裡不標記處理成功，讓這筆訊息在下一輪輪詢時被重試
            
            await session.commit()