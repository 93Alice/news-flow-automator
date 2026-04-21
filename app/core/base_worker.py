import logging
import json
from abc import ABC, abstractmethod
from sqlalchemy import select, update, insert
from app.schemas.events import SystemEvent
from app.core.exceptions import TransientError, PermanentError
from app.core.fsm import TaskStatus
from app.models.database import TaskRecord, OutboxMessage, IdempotencyLog

class BaseWorker(ABC):
    """
    所有 Worker 的抽象基底類別。
 
    這裡用 Template Method Pattern 把流程的骨架固定下來：
    包含冪等性檢查、FSM 狀態更新、錯誤分類處理等通用邏輯，
    讓子類別只需要專注實作 process() 這個核心業務方法就好。
    """

    def __init__(self, event_bus, db_session_factory, consumer_group: str):
        self.bus = event_bus
        self.db_factory = db_session_factory
        self.group = consumer_group
        self.max_retries = 3

    @abstractmethod
    async def process(self, event: SystemEvent) -> dict:
        """由子類別實作具體業務邏輯，回傳 payload 字典"""
        pass

    async def handle_message(self, msg_id: str, content: dict):
        """
        每次從 Message Queue 收到訊息時的統一入口。
 
        流程：
        1. 先把原始訊息反序列化成 SystemEvent 物件，若格式錯誤直接進 DLQ
        2. 做冪等性檢查，避免同一事件被重複處理
        3. 把任務狀態機切換到 ANALYZING，代表正在處理中
        4. 呼叫子類別的 process() 執行業務邏輯
        5. 根據成功或失敗的類型，走不同的後續處理路徑
        """        
        # Step 1: 解析 Event
        try:
            event = SystemEvent.parse_raw(content['payload'])
        except Exception as e:
            logging.error(f"Schema Validation Fail: {e}")
            await self.bus.move_to_dlq(msg_id, f"Schema Fail: {e}")
            return

        # 使用 db_factory 建立 session
        async with self.db_factory() as session:
            # Step 2: 冪等性檢查
            if await self._is_processed(session, event.meta.event_id):
                logging.info(f"Event {event.meta.event_id} already done. Skipping.")
                return

            # Step 3: 將任務狀態更新為「處理中」，確保狀態機不會停在 PENDING
            await self._update_fsm(session, event.meta.trace_id, TaskStatus.ANALYZING)
            await session.commit()

        # Step 4: 執行業務邏輯，並根據例外類型走不同路徑
        try:
            result_payload = await self.process(event)
            # 成功
            await self._handle_success(event, result_payload)
            
        except TransientError as e:
            # 6. 暫時性錯誤（例如網路逾時、API 限流），觸發重試機制
            logging.warning(f"Transient error for {event.meta.trace_id}: {e}")
            await self._handle_transient_failure(event, e)
            
        except (PermanentError, Exception) as e:
            # 永久性錯誤（例如參數錯誤、權限問題），直接送進 DLQ
            logging.error(f"Permanent error for {event.meta.trace_id}: {e}")
            await self._handle_permanent_failure(event, e)

    # --- 成功/失敗的後續處理邏輯 ---

    async def _handle_success(self, event: SystemEvent, result: dict):
        """
        成功路徑：在同一個 Transaction 內原子化地完成兩件事：
        1. 把 FSM 狀態切到 COMPLETED
        2. 寫入冪等性日誌，確保這個 event_id 之後不會被重複處理
        """
        async with self.db_factory() as session:
            async with session.begin():
                await self._update_fsm(session, event.meta.trace_id, TaskStatus.COMPLETED)
                await self._mark_idempotency(session, event.meta.event_id)
                # 子類別可以在這裡擴充，把後續要觸發的事件寫進 Outbox

    async def _handle_transient_failure(self, event: SystemEvent, error: Exception):
        """處理重試：寫入 Outbox 供 Relay 發送"""
        if event.meta.retry_count >= self.max_retries:
            await self._handle_permanent_failure(event, error)
            return

        event.meta.retry_count += 1
        # 依照次數決定不同的 Retry Topic (Multi-level Delay Queue)
        retry_topic = f"RETRY_TOPIC_{min(event.meta.retry_count, 2)}"
        
        async with self.db_factory() as session:
            async with session.begin(): # BEGIN TRANSACTION
                # FSM 更新與 Outbox 寫入放在同一個 Transaction，確保原子性               
                await self._update_fsm(session, event.meta.trace_id, TaskStatus.RETRYING)
                await self._add_to_outbox(session, retry_topic, event)
                logging.info(f"Task {event.meta.trace_id} added to {retry_topic} outbox.")

    async def _handle_permanent_failure(self, event: SystemEvent, error: Exception):
        """
        永久失敗路徑：把 FSM 標記為 FAILED，並將訊息送進 DLQ（Dead Letter Queue）。
 
        進 DLQ 的訊息代表這個任務已經無法自動恢復，
        通常需要人工介入或後續 Ops 工具來處理。
        """
        async with self.db_factory() as session:
            async with session.begin():
                await self._update_fsm(session, event.meta.trace_id, TaskStatus.FAILED)
        
        # DLQ 發送
        await self.bus.move_to_dlq(str(event.meta.event_id), str(error))

    # --- 工具方法 (Persistence Helpers) ---

    async def _update_fsm(self, session, trace_id: str, status: TaskStatus):
        """根據 trace_id 更新對應任務的 FSM 狀態"""
        stmt = update(TaskRecord).where(TaskRecord.task_id == trace_id).values(status=status)
        await session.execute(stmt)

    async def _add_to_outbox(self, session, topic: str, event: SystemEvent):
        """
        將事件寫入 Outbox Table，讓 Relay Service 非同步搬運到 Message Queue。
 
        這裡特別用 event.json() 再 json.loads() 做一次轉換，
        是為了讓 UUID 這類特殊型別能被正確序列化成字串，
        避免直接用 .dict() 時 UUID 物件無法被資料庫 JSON 欄位接受。
        """
        
        # 使用 Pydantic 的 json() 方法將所有物件轉換為字串，再轉回 dict
        # 這樣 UUID 會自動變成字串格式
        clean_payload = json.loads(event.json())
        
        new_message = OutboxMessage(
            topic=topic,
            payload=clean_payload, # 現在是純 JSON 格式
            partition_key=event.meta.partition_key,
            processed=False
        )
        session.add(new_message)

    async def _is_processed(self, session, event_id: str) -> bool:
        """
        檢查冪等性標記"，確認這個 event_id 是否已經被處理過。
 
        key 的格式是 {consumer_group}:{event_id}，
        加上 group 的前綴是為了讓不同的 Worker 各自維護獨立的冪等性紀錄，
        避免跨 group 的誤判。
        """        
        key = f"{self.group}:{event_id}"
        stmt = select(IdempotencyLog).where(IdempotencyLog.key == key)
        result = await session.execute(stmt)
        return result.scalar_one_or_none() is not None

    async def _mark_idempotency(self, session, event_id: str):
        """成功處理後，把這個 event_id 寫進冪等性日誌，防止未來重複處理"""
        key = f"{self.group}:{event_id}"
        session.add(IdempotencyLog(key=key))