import json
import logging
from datetime import datetime
import redis.asyncio as redis
import redis.exceptions as redis_exceptions

from app.config import settings
from app.core.event_bus import AbstractEventBus
from app.schemas.events import SystemEvent

class RedisEventBus(AbstractEventBus):
    """
    以 Redis Streams 實作的 Event Bus。
 
    Redis Streams 內建 Consumer Group 機制，
    支援多消費者競爭消費、訊息 Ack、以及 PEL（Pending Entries List）追蹤未確認訊息，
    用來實作可靠的事件傳遞。
    """    
    def __init__(self):
        # 建立異步 Redis 連線，decode_responses=True 讓回傳值自動解碼成字串
        self.client = redis.from_url(settings.REDIS_URL, decode_responses=True)

    async def publish(self, topic: str, event: SystemEvent):
        """
        直接發送事件，適用於不需要 Transactional 保證的場景。
        會把 SystemEvent 物件序列化後交給 publish_raw 處理。
        """
        payload_data = event.dict()
        await self.publish_raw(
            topic=topic,
            payload=payload_data,
            partition_key=event.meta.partition_key
        )

    async def publish_raw(self, topic: str, payload: dict, partition_key: str):
        """
        核心的發送方法，主要給 Relay Service 呼叫。
 
        這裡用 XADD 把訊息寫進 Redis Stream，
        id="*" 代表讓 Redis 自動產生訊息 ID（基於時間戳），
        統一把 payload 包在 "payload" 欄位裡，方便消費端統一解析。
        """
        try:
            # 統一包裝在 payload 欄位中，與 subscribe 端解析邏輯對應
            await self.client.xadd(
                topic,
                {"payload": json.dumps(payload, default=str)},
                id="*"  # 由 Redis 自動產生訊息 ID
            )
        except Exception as e:
            logging.error(f"Redis XADD failed on topic {topic}: {e}")
            raise

    async def subscribe(self, topic: str, consumer_group: str, handler):
        """
        以 Consumer Group 模式持續消費指定 Topic 的訊息。
 
        這裡用 XREADGROUP 而不是普通的 XREAD，
        原因是 Consumer Group 可以讓多個 Worker 實例分攤訊息，
        同時透過 Ack 機制確保每條訊息至少被成功處理一次。
        如果沒有 Ack，訊息會留在 PEL 裡等待重新投遞，不會憑空消失。
        """
        # 建立 Consumer Group，mkstream=True 代表 Topic 不存在時自動建立
        # 如果 Group 已存在，Redis 會回傳 BUSYGROUP 錯誤，這裡直接忽略
        try:
            await self.client.xgroup_create(topic, consumer_group, id="0", mkstream=True)
        except redis_exceptions.ResponseError as e:
            if "BUSYGROUP" not in str(e):
                raise

        logging.info(f"Subscribed to {topic} as group {consumer_group}")

        while True:
            try:
                # XREADGROUP 的 ">" 代表只讀取還沒被分配給任何 Consumer 的新訊息
                # block=5000 是長輪詢（Long Polling），最多等 5 秒，減少空轉造成的 CPU 浪費
                messages = await self.client.xreadgroup(
                    consumer_group, 
                    "worker-instance", # 實務上可用 hostname 或 pod name 來區分不同實例
                    {topic: ">"}, 
                    count=1, 
                    block=5000
                )
                
                if not messages:
                    continue

                for stream, msgs in messages:
                    for msg_id, content in msgs:
                        try:
                            # 執行 Worker 的 handle_message
                            await handler(msg_id, content)
                            
                            # 成功處理後發送 ACK，Redis 才會從 PEL 中移除這條訊息
                            await self.client.xack(topic, consumer_group, msg_id)
                        except Exception as e:
                            # 這裡的錯誤通常由 BaseWorker 內部的 try-except 攔截
                            # 若有未預期的例外漏到這層，紀錄日誌但不 ACK，訊息會留在 PEL (Pending Entries List)，等待後續重新投遞或人工處理
                            logging.error(f"Unexpected error processing {msg_id}: {e}")
                            
            except Exception as e:
                logging.error(f"Subscription loop error: {e}")
                await asyncio.sleep(1)  # 連線類錯誤時稍作停頓，避免瘋狂重連

    async def move_to_dlq(self, event_id: str, reason: str):
        """
        把無法被正常處理的訊息送進 Dead Letter Queue（DLQ）。
 
        進 DLQ 的訊息不會再被自動重試，
        目的是讓 Ops 工程師可以集中在這裡查看所有異常訊息，
        再決定要手動重送、修復後重送，還是直接捨棄。
        """
        dlq_data = {
            "origin_event_id": str(event_id),
            "reason": str(reason),
            "ts": datetime.utcnow().isoformat()
        }
        await self.client.xadd("DEAD_LETTER_QUEUE", dlq_data)
        logging.warning(f"Message {event_id} moved to DLQ. Reason: {reason}")