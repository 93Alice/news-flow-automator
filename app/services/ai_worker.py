import logging
from google import genai
from app.core.base_worker import BaseWorker
from app.core.exceptions import TransientError, PermanentError
from app.schemas.events import SystemEvent, EventMetadata, EventType
from app.config import settings
from app.core.fsm import TaskStatus

class AISummaryWorker(BaseWorker):
    """
    負責呼叫 Gemini API 對抓回來的新聞內容進行摘要生成。
    完成後會把通知事件寫進 Outbox，等待 Relay Service 搬運到 NOTIFY_TOPIC。
    """    
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.client = genai.Client(api_key=settings.GEMINI_API_KEY)

    async def process(self, event: SystemEvent) -> dict:
        """
        核心業務邏輯：組合 Prompt 並呼叫 Gemini API 取得摘要。
 
        這裡把錯誤細分成兩類：
        - 429、5xx 等 API 問題歸類為 TransientError，觸發重試
        - 其餘（參數錯誤、回傳空值等）歸類為 PermanentError，直接進 DLQ
        """
        raw_content = event.payload.get("raw_content", "")
        topic = event.payload.get("target_topic", "一般")

        if not raw_content:
            raise PermanentError("Payload missing raw_content")

        prompt = (
            f"你是一位專業的新聞編輯。請針對以下關於「{topic}」的內容進行彙整摘要。\n"
            "要求：\n"
            "1. 必須使用繁體中文。\n"
            "2. 格式：請用條列式列出 3 個今日重點。\n"
            "3. 重要：不要使用 Markdown 語法（例如 ** 或 *）。\n"
            "4. 強調方式：關鍵字請改用【 】括號標示，例如：【市場動向】。\n"
            "5. 內容：直接輸出摘要，不要包含任何開場白。\n\n"
            f"待處理內容：\n{str(raw_content)}"
        )

        try:
            response = self.client.models.generate_content(
                model="gemini-flash-latest", 
                contents=prompt
            )
            
            if not response or not response.text:
                raise PermanentError("Gemini returned no valid text")

            summary_text = response.text.strip()
            logging.info(f"--- [Step 4] Gemini Success: {event.meta.trace_id} ---")
            
            return {
                "summary": summary_text,
                "topic": topic,
                "trace_id": event.meta.trace_id
            }

        except Exception as e:
            err_str = str(e).lower()
            # 429 限流、配額超限、逾時、5xx 服務不穩定，這些都是暫時性的，值得重試            
            if any(x in err_str for x in ["429", "quota", "limit", "timeout", "500", "503", "unavailable"]):
                raise TransientError(f"API Temporary Issue: {e}") 
            # 其他錯誤通常代表請求本身有問題，重試也沒用            
            raise PermanentError(f"Gemini Permanent Failure: {e}") 

    async def _handle_success(self, event: SystemEvent, result: dict):
        """
        覆寫父類別的成功處理方法，在原本的 FSM 更新和冪等性記錄之外，
        額外把通知事件寫進 Outbox，確保「摘要完成」和「觸發通知」這兩件事是原子的。
 
        這樣的好處是：即使在寫完 Outbox 之後系統崩潰，
        重啟後 Relay 仍然可以找到這筆通知事件並重新發送，不會漏掉。
        """
        async with self.db_factory() as session:
            async with session.begin():
                # 在同一個 Transaction 內完成三件事，確保原子性                
                # 1. 更新 FSM 狀態至 COMPLETED
                await self._update_fsm(session, event.meta.trace_id, TaskStatus.COMPLETED)
                
                # 2. 記錄冪等性日誌，防止這個事件被重複處理
                await self._mark_idempotency(session, event.meta.event_id)
                
                # 3. 把下一個階段（推播通知）的事件寫進 Outbox，等 Relay 搬運
                # 名稱必須對齊 EventType.NOTIFICATION_REQUESTED
                summary = result.get("summary", "N/A")
                topic = result.get("topic", "科技")
                
                notify_event = SystemEvent(
                    meta=EventMetadata(
                        trace_id=event.meta.trace_id,
                        partition_key=event.meta.partition_key,
                        seq=event.meta.seq + 1  # seq 遞增，確保事件有序
                    ),
                    event_type=EventType.NOTIFICATION_REQUESTED, # 這裡與 schemas/events.py 一致
                    payload={
                        "summary": summary,
                        "topic": topic,
                        "trace_id": event.meta.trace_id
                    }
                )
                
                # 寫入 Outbox，等待 Relay Service 搬運至 NOTIFY_TOPIC
                await self._add_to_outbox(session, "NOTIFY_TOPIC", notify_event)
                
                # 保留列印以便調試
                print(f"\n✨ [AI SUMMARY RESULT FOR {event.meta.trace_id}] ✨")
                print(f"{summary}")
                print(f"{'='*50}\n")
                
                logging.info(f"--- [Final Success] Task {event.meta.trace_id} and Notify Event Staged! ---")