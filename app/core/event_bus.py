from abc import ABC, abstractmethod
from app.schemas.events import SystemEvent

class AbstractEventBus(ABC):
    """
    Event Bus 的抽象介面。
 
    這樣設計的好處是：上層的 Worker 和 Relay 都只依賴這個介面，
    不直接耦合到 Redis 或任何具體的 MQ 實作。
    之後如果要換成 Kafka 或 RabbitMQ，只需要換掉實作類別就好，
    上層的業務邏輯完全不需要動。
    """

    @abstractmethod
    async def publish(self, topic: str, event: SystemEvent):
        """
        發送事件到指定的 Topic。
        必須帶上 Partition Key 來確保相同任務的事件能被依序處理。
        """
        pass

    @abstractmethod
    async def subscribe(self, topic: str, consumer_group: str, handler):
        """
        訂閱指定 Topic，以 Consumer Group 模式消費訊息。
        支援 Ack 機制，確保訊息處理失敗時不會被誤刪。
        """
        pass

    @abstractmethod
    async def move_to_dlq(self, event: SystemEvent, reason: str):
        """
        當一個訊息發生永久性失敗（也就是 Poison Message）時，
        把它移到 Dead Letter Queue，避免無限重試阻塞整個 Pipeline。
        """
        pass