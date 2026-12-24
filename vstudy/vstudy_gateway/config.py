"""Configuration settings for VStudy Gateway."""

from pathlib import Path
from pydantic_settings import BaseSettings, SettingsConfigDict

BASE_DIR = Path(__file__).resolve().parent.parent


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=str(BASE_DIR / ".env"),
        env_file_encoding="utf-8",
        extra="ignore",
    )

    vstudy_origin: str = "https://vstudy.saveetha.com"
    vstudy_api_base: str = "https://admission.saveetha.com"

    host: str = "127.0.0.1"
    port: int = 8787
    local_api_key: str = ""

    keepalive_check_interval_seconds: int = 60
    refresh_before_expiry_seconds: int = 120
    max_refresh_age_seconds: int = 720

    session_file: str = "data/session.json"
    browser_profile_dir: str = "data/browser_profile"

    # Neon Postgres sync & WingMan push notifications
    database_url: str = ""
    neon_sync_enabled: bool = True
    neon_sync_interval_seconds: int = 180
    vstudy_session_in_db: bool = False
    vstudy_cloud_import_url: str = ""
    wingman_sync_url: str = ""
    wingman_webhook_url: str = ""
    wingman_api_key: str = ""
    student_timezone: str = "Asia/Kolkata"

    @property
    def session_path(self) -> Path:
        p = Path(self.session_file)
        return p if p.is_absolute() else BASE_DIR / p

    @property
    def browser_profile_path(self) -> Path:
        p = Path(self.browser_profile_dir)
        return p if p.is_absolute() else BASE_DIR / p


settings = Settings()
