import os
from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    """
    系統的全域設定模型，負責從 .env 檔案讀取並驗證所有必要的設定值。
 
    用 Pydantic 的 BaseSettings 來管理設定有幾個好處：
    1. 啟動時自動驗證，缺少必要的環境變數會立即報錯，而不是在執行途中才爆炸
    2. 型別轉換是自動的，例如 PORT 字串會自動轉成 int
    3. 可以搭配 .env 檔案在本機開發，部署時再換成實際的環境變數，介面一致
 
    extra="ignore" 的目的是允許環境中存在未定義的變數，
    這樣不同環境的 .env 檔案有多餘的設定也不會讓 Pydantic 報錯。
    """
    # 核心基礎設施設定
    DATABASE_URL: str  # 資料庫連線字串，例如 postgresql+asyncpg://...
    REDIS_URL: str     # Redis 連線字串，例如 redis://localhost:6379
    
    # AI 服務設定
    GEMINI_API_KEY: str = ""  # 預設空字串，允許在不使用 AI 功能時不設定

    # LINE Messaging API 設定 (對應 Notification Worker 需求)
    # 變數名稱與 .env 中的 KEY 對應
    LINE_CHANNEL_ACCESS_TOKEN: str # 呼叫 LINE Push API 的授權 Token
    LINE_TARGET_ID: str            # 推播目標的 LINE User ID 或 Group ID

    # 讀取 .env 檔案配置
    # extra="ignore" 允許環境變數中存在未定義的欄位，防止 Pydantic 報錯
    model_config = SettingsConfigDict(
        env_file=".env",
        extra="ignore"
    )

# 全域單例，讓各模組直接 import 使用，避免重複初始化
settings = Settings()