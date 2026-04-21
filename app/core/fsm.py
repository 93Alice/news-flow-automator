from enum import Enum

class TaskStatus(str, Enum):
    """
    定義一個任務在整個生命週期中所有可能的狀態。
    繼承 str 是為了讓這個 Enum 可以直接被 SQLAlchemy 的 Enum 欄位儲存。
    """    
    PENDING = "PENDING"      # 任務剛建立，尚未開始處理
    INGESTING = "INGESTING"   # 正在抓取原始資料
    DEDUPING = "DEDUPING"    # 正在進行去重判斷
    ANALYZING = "ANALYZING"   # 正在進行 AI 分析或摘要
    COMPLETED = "COMPLETED"   # 全部流程成功完成
    FAILED = "FAILED"         # 發生永久性錯誤，任務終止
    RETRYING = "RETRYING"     # 發生暫時性錯誤，等待重試

class StateMachine:
    """
    狀態轉移的驗證器。
 
    這裡用白名單的方式定義每個狀態允許轉移到哪些狀態，
    防止狀態亂跳（例如不能從 COMPLETED 直接回到 PENDING）。
    這樣可以保證整個任務的生命週期是可預測的。
    """
 
    # 每個狀態對應到「允許轉移的目標狀態」清單
    _transitions = {
        TaskStatus.PENDING: [TaskStatus.INGESTING, TaskStatus.FAILED],
        TaskStatus.INGESTING: [TaskStatus.DEDUPING, TaskStatus.FAILED],
        TaskStatus.DEDUPING: [TaskStatus.ANALYZING, TaskStatus.FAILED],
        TaskStatus.ANALYZING: [TaskStatus.COMPLETED, TaskStatus.FAILED, TaskStatus.RETRYING],
        TaskStatus.RETRYING: [TaskStatus.ANALYZING, TaskStatus.FAILED],
    }

    @classmethod
    def can_transition(cls, current: TaskStatus, to: TaskStatus) -> bool:
        """檢查從 current 狀態轉移到 to 狀態是否合法"""        
        return to in cls._transitions.get(current, [])