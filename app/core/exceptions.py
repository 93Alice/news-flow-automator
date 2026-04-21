class BaseSystemError(Exception):
    """系統層級的基底例外，所有自訂錯誤都繼承這裡"""
    def __init__(self, message: str):
        self.message = message
        super().__init__(self.message)

class TransientError(BaseSystemError):
    """
    暫時性錯誤，代表這個問題「等一下可能就好了」。
 
    常見情境：網路逾時、API 回傳 429 限流、資料庫連線短暫中斷。
    捕捉到這類錯誤時，會觸發重試機制，把事件寫進 Outbox 等待稍後重送。
    """
    pass

class PermanentError(BaseSystemError):
    """
    永久性錯誤，代表這個問題「重試再多次也沒用」。
 
    常見情境：請求參數格式錯誤、API Token 失效、內容違反安全性規範。
    捕捉到這類錯誤時，會直接把訊息送進 DLQ，需要人工介入處理。
    """
    pass