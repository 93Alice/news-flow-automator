from sqlalchemy import Column, String, DateTime, JSON, Boolean, Integer, Enum as SQLEnum
from sqlalchemy.ext.declarative import declarative_base
from datetime import datetime
from app.core.fsm import TaskStatus

Base = declarative_base()

class TaskRecord(Base):
    """
    記錄每一個任務目前的 FSM 狀態。
 
    task_id 對應 Event 裡的 trace_id，
    用來追蹤同一個任務在整個 Pipeline 中的完整生命週期。
    """    
    __tablename__ = "tasks"
    task_id = Column(String, primary_key=True, index=True)
    status = Column(SQLEnum(TaskStatus), default=TaskStatus.PENDING)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

class OutboxMessage(Base):
    """
    Transactional Outbox Table。
 
    這張表是實現「資料庫更新和事件發送原子性」的關鍵：
    業務邏輯把要發送的事件寫進這張表（和其他業務資料在同一個 Transaction），
    再由 Relay Service 負責把這些訊息異步搬運到 Redis Streams。
    processed 欄位用來標記哪些訊息已經被 Relay 成功發送。
    """
    __tablename__ = "outbox"
    id = Column(Integer, primary_key=True, autoincrement=True)
    # 目標 Redis Topic
    topic = Column(String, nullable=False)
    # 完整的 Event 內容
    payload = Column(JSON, nullable=False)
    # 用於確保同一任務的訊息有序消費
    partition_key = Column(String)
    # Relay 成功發送後標記為 True
    processed = Column(Boolean, default=False)
    created_at = Column(DateTime, default=datetime.utcnow)

class IdempotencyLog(Base):
    """
    冪等性日誌，確保同一個事件不會被重複處理。
 
    key 的格式是 {consumer_group}:{event_id}，
    加上 consumer_group 前綴是為了讓不同 Worker 各自維護獨立的冪等性紀錄，
    避免一個 Worker 的處理紀錄誤影響到另一個 Worker 的判斷。
    """    
    __tablename__ = "idempotency_logs"
    key = Column(String, primary_key=True)
    processed_at = Column(DateTime, default=datetime.utcnow)