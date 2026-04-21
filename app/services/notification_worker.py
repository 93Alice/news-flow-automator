import logging
import httpx
from app.core.base_worker import BaseWorker
from app.core.exceptions import TransientError, PermanentError
from app.schemas.events import SystemEvent
from app.config import settings

class NotificationWorker(BaseWorker):
    """
    Pipeline 的最後一個 Worker，負責透過 LINE Messaging API 推播新聞摘要給使用者。
 
    這個 Worker 的設計重點在於嚴格區分哪些錯誤值得重試、哪些不值得，
    避免因為永久性錯誤（例如 Token 失效）而造成無效的重試風暴。
    """

    async def process(self, event: SystemEvent) -> dict:
        """
        組合 LINE Messaging API 的請求格式，呼叫推播 API。
 
        錯誤分類策略：
        - 429 和 5xx：屬於暫時性問題，觸發重試
        - 401、400：Token 失效或格式錯誤，重試也沒用，直接進 DLQ
        - 網路層錯誤（逾時、DNS 失敗）：屬於暫時性問題，觸發重試
        """
        summary = event.payload.get("summary")
        topic = event.payload.get("topic", "科技")
        target_id = settings.LINE_TARGET_ID 

        # 參數校驗：Permanent Error 判定
        # 確保內容與憑證存在，否則進入 DLQ 以免無效重試
        if not summary:
            logging.error(f"--- [Step 10] Permanent Fail: Payload missing 'summary' ---")
            raise PermanentError(f"Payload missing 'summary' for trace_id: {event.meta.trace_id}")
        
        if not settings.LINE_CHANNEL_ACCESS_TOKEN:
            logging.error(f"--- [Step 10] Permanent Fail: LINE_CHANNEL_ACCESS_TOKEN is empty ---")
            raise PermanentError("LINE_CHANNEL_ACCESS_TOKEN is missing in environment settings")

        # 組合 LINE Messaging API 的請求 payload
        payload = {
            "to": target_id,
            "messages": [
                {
                    "type": "text",
                    "text": f"今日【{topic}】重點摘要：\n\n{summary}"
                }
            ]
        }

        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {settings.LINE_CHANNEL_ACCESS_TOKEN}"
        }

        try:
            # 執行 API 呼叫
            async with httpx.AsyncClient(timeout=10.0) as client:
                response = await client.post(
                    "https://api.line.me/v2/bot/message/push",
                    json=payload,
                    headers=headers
                )

                # --- 錯誤處理 ---
                
                # Transient Error (暫時性錯誤，可重試)
                # 429: 達到發送上限, 5xx: LINE 伺服器不穩
                if response.status_code == 429 or response.status_code >= 500:
                    logging.warning(f"--- [Step 5] Transient Fail ({response.status_code}) ---")
                    raise TransientError(f"LINE API Retry Required: {response.status_code}")

                # Permanent Error (永久性錯誤，進入 DLQ)
                # 401: Token 失效, 400: 格式錯誤或 ID 不存在
                elif response.status_code != 200:
                    error_detail = response.text
                    logging.error(f"--- [Step 10] Permanent Fail: {error_detail} ---")
                    raise PermanentError(f"LINE API Permanent Failure: {response.status_code} - {error_detail}")

                logging.info(f"--- [Step 4 Success] Push Notification Sent: {event.meta.trace_id} ---")
                return {"status": "pushed", "type": "messaging_api"}

        except httpx.RequestError as e:
            # 網絡抖動、連線超時等屬於暫時性錯誤，觸發重試機制
            logging.warning(f"--- [Step 5] Network Transient Fail: {str(e)} ---")
            raise TransientError(f"Network error: {str(e)}")

    async def _handle_success(self, event: SystemEvent, result: dict):
        """
        覆寫父類別的成功處理方法。
 
        這個 Worker 是 Pipeline 的終點，所以不需要把下一個事件寫進 Outbox，
        只需要記錄冪等性日誌，確保同一則通知不會被重複推播給使用者。
        """
        async with self.db_factory() as session:
            async with session.begin():
                await self._mark_idempotency(session, event.meta.event_id)
                logging.info(f"--- [Final Success] Notification Task {event.meta.trace_id} Finished ---")