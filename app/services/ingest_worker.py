import logging
import httpx
import xml.etree.ElementTree as ET
from urllib.parse import quote
from datetime import datetime
from uuid import uuid4
from app.core.base_worker import BaseWorker
from app.core.exceptions import TransientError, PermanentError
from app.schemas.events import SystemEvent, EventMetadata, EventType
from app.models.database import TaskRecord
from app.core.fsm import TaskStatus

class IngestWorker(BaseWorker):
    """
    Pipeline 的第一個 Worker，負責根據關鍵字抓取 Google News RSS 資料，
    解析後交棒給 AI Summary Worker 繼續處理。
    """
    
    async def process(self, event: SystemEvent) -> dict:
        """
        核心業務邏輯：用 URL encode 後的關鍵字組成 RSS 搜尋網址，
        抓回 XML 後解析出新聞標題和連結，整理成結構化文字供下游 AI Worker 使用。
        """
        target_topic = event.payload.get("target_topic", "科技")
        # 關鍵字需要 URL encode，確保中文字和特殊符號不會破壞 URL 格式
        search_url = f"https://news.google.com/rss/search?q={quote(target_topic)}&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"
        
        logging.info(f"--- [DEBUG] Starting fetch for URL: {search_url} ---")
        
        try:
            # 1. 抓取 RSS 資料
            async with httpx.AsyncClient(timeout=20.0, follow_redirects=True) as client:
                response = await client.get(search_url)
                
                # [DEBUG] 檢查回應狀態與長度
                logging.info(f"--- [DEBUG] HTTP Status: {response.status_code}, Body Length: {len(response.text)} ---")

                # 5xx 視為伺服器暫時性問題，值得重試
                if response.status_code >= 500:
                    raise TransientError(f"Provider server error: {response.status_code}")
                elif response.status_code != 200:
                    raise PermanentError(f"Site unreachable: {response.status_code}")

                # [DEBUG] 預覽前 500 個字元，確認是否為 <rss> 格式
                logging.info(f"--- [DEBUG] Raw Content Preview: {response.text[:500]} ---")

                # 2. 解析 XML 內容，若格式不合法（例如收到 HTML 阻擋頁），視為永久性錯誤
                try:
                    root = ET.fromstring(response.text)
                except ET.ParseError as pe:
                    logging.error(f"--- [DEBUG] XML Parse Error: {pe} ---")
                    # 如果解析失敗，通常是因為抓到了 HTML 阻擋頁面
                    raise PermanentError(f"Invalid XML format from provider: {str(pe)}")

                items = root.findall(".//item")
                logging.info(f"--- [DEBUG] Found {len(items)} <item> tags in XML ---")
                
                if not items:
                    # 沒有找到任何新聞條目，可能是關鍵字沒有對應結果，視為永久性錯誤
                    logging.error(f"--- [DEBUG] No <item> tags found for topic: {target_topic} ---")
                    raise PermanentError(f"No results found for topic: {target_topic}")

                # 最多取前 5 筆，避免 payload 過大影響後續 AI Worker 的處理效率
                clean_items = []
                for item in items[:5]:
                    title = item.find("title").text if item.find("title") is not None else "無標題"
                    link = item.find("link").text if item.find("link") is not None else "無連結"
                    clean_items.append(f"【新聞標題】：{title}\n【連結】：{link}")

                structured_content = "\n\n---\n\n".join(clean_items)
                logging.info(f"Successfully fetched {len(clean_items)} items for TOPIC: {target_topic}")
                
                return {
                    "target_topic": target_topic,
                    "raw_content": structured_content, 
                    "ingested_at": datetime.utcnow().isoformat()
                }

        except httpx.RequestError as e:
            # 網路層的問題（DNS 失敗、連線逾時等）屬於暫時性錯誤
            raise TransientError(f"Network issue: {str(e)}")
        except Exception as e:
            # 把已知的自訂例外直接向上拋，不讓它被包成 PermanentError            
            if isinstance(e, (TransientError, PermanentError)):
                raise e
            logging.error(f"--- [DEBUG] Unexpected Exception: {str(e)} ---")
            raise PermanentError(f"Unexpected processing error: {str(e)}")

    async def _handle_success(self, event: SystemEvent, result: dict):
        """
        覆寫父類別的成功處理方法，在 Transaction 內除了更新 FSM 和記錄冪等性，
        還要把下一個階段（AI 摘要）的觸發事件寫進 Outbox，完成 Pipeline 的交棒。
        """
        async with self.db_factory() as session:
            async with session.begin():
                # 在同一個 Transaction 內完成三件事，確保原子性
                # 1. 把 FSM 狀態切到 COMPLETED
                await self._update_fsm(session, event.meta.trace_id, TaskStatus.COMPLETED)
                
                # 2. 記錄冪等性，確保這個事件不會被重複執行
                await self._mark_idempotency(session, event.meta.event_id)
                
                # 3. 將資料交棒給下一個 Worker (AI_TOPIC)
                # 把 AI 摘要任務的事件寫進 Outbox，等 Relay 搬到 AI_TOPIC
                ai_event = SystemEvent(
                    meta=EventMetadata(
                        trace_id=event.meta.trace_id,
                        partition_key=event.meta.partition_key,
                        seq=event.meta.seq + 1  # seq 遞增確保事件有序
                    ),
                    event_type=EventType.RAW_DATA_FETCHED, 
                    payload={
                        "raw_content": result.get("raw_content"),
                        "target_topic": result.get("target_topic"),
                        "trace_id": event.meta.trace_id
                    }
                )
                await self._add_to_outbox(session, "AI_TOPIC", ai_event)
                
                logging.info(f"--- [Step 4 Success] Ingest done, AI Summary Staged: {event.meta.trace_id} ---")

    async def start_new_ingestion(self, url: str = "", topic: str = "科技"):
        """
        Pipeline 的入口點，由 API Gateway 或 Scheduler 呼叫。
 
        在同一個 Transaction 內建立 TaskRecord 並把初始事件寫進 Outbox，
        這樣可以確保「任務建立」和「事件發送」是原子的：
        要麼兩件事都成功，要麼兩件事都不發生。
        """
        trace_id = str(uuid4())
        async with self.db_factory() as session:
            async with session.begin():
                # 建立 FSM 記錄，初始狀態設為 INGESTING                
                new_task = TaskRecord(
                    task_id=trace_id,
                    status=TaskStatus.INGESTING
                )
                session.add(new_task)

                # 把初始事件寫進 Outbox，等 Relay 搬到 MAIN_TOPIC
                initial_event = SystemEvent(
                    meta=EventMetadata(
                        trace_id=trace_id,
                        # 用 trace_id 作為 partition key，確保同任務有序
                        partition_key=trace_id,
                        seq=1
                    ),
                    event_type=EventType.NEWS_INGESTED,
                    payload={
                        "source_url": url,
                        "target_topic": topic
                    }
                )
                await self._add_to_outbox(session, "MAIN_TOPIC", initial_event)
                logging.info(f"New Ingestion Task Staged: {trace_id} for Topic: {topic}")