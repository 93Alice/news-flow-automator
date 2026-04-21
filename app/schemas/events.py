from datetime import datetime
from enum import Enum
from typing import Any, Dict
from uuid import UUID, uuid4
from pydantic import BaseModel, Field

class EventType(str, Enum):
    """
    定義系統中所有可能的事件型別。
 
    每種 EventType 對應到 Pipeline 中的一個階段，
    Worker 訂閱特定的 Topic，並根據 event_type 判斷要執行哪種業務邏輯。
    """
    # 這裡的變數名稱必須與 Worker 程式碼中引用的屬性名完全一致
    NEWS_INGESTED = "news.ingested"          # 初始任務進入系統，觸發 Ingest Worker
    RAW_DATA_FETCHED = "news.analyzed"      # 原始資料抓取完成，觸發 AI 摘要
    SUMMARY_GENERATED = "news.summary.created" # AI 摘要生成完成
    
    # 解決 AttributeError
    NOTIFICATION_REQUESTED = "news.notified" # 請求推送通知，觸發 Notification Worker

class EventMetadata(BaseModel):
    """
    事件的元數據，負責承載和整個 Pipeline 管控相關的資訊，
    包含冪等性所需的 event_id、追蹤用的 trace_id、重試計數等。
    """
    event_id: UUID = Field(default_factory=uuid4)
    trace_id: str          # 追蹤整個 FSM 生命週期的唯一 ID
    partition_key: str     # 確保相同任務的事件被同一個 Consumer 有序處理
    seq: int = 0           # 事件序號，用來確保同一任務的事件不會亂序
    retry_count: int = 0   # 記錄目前已重試的次數，配合多層級重試佇列使用
    version: str = "v1"
    timestamp: datetime = Field(default_factory=datetime.utcnow)

class SystemEvent(BaseModel):
    """
    系統的通用事件格式。
 
    把 meta（管控資訊）和 payload（業務資料）分開，
    是為了讓基底框架可以在不理解業務的情況下處理重試、冪等性、DLQ 等邏輯，
    只有子類別的 process() 需要去解析 payload 的具體內容。
    """
    meta: EventMetadata
    event_type: EventType
    payload: Dict[str, Any]