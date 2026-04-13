from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict

from .splunk_client import SplunkConfig


ROOT_DIR = Path(__file__).resolve().parents[2]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=ROOT_DIR / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_name: str = "Cortex AIOps Backend"
    app_env: str = "local"
    frontend_allowed_origins: str = "http://localhost:5173,http://127.0.0.1:5173"
    splunk_base_url: str
    splunk_username: str | None = None
    splunk_password: str | None = None
    splunk_bearer_token: str | None = None
    splunk_owner: str = "admin"
    splunk_app: str = "search"
    splunk_verify_ssl: bool = False
    splunk_timeout_seconds: float = 30.0
    splunk_default_saved_search: str = "aiops_local_metrics_rollup"
    redis_url: str = "redis://localhost:6379/0"
    redis_stream_name: str = "alerts_stream"
    redis_enabled: bool = True
    postgres_url: str = "postgresql+psycopg2://admin:admin@localhost:5432/metricsdb"
    feedback_db_enabled: bool = True
    aiops_background_polling: bool = False
    aiops_poll_interval_seconds: float = 30.0
    state_file_path: str = str(ROOT_DIR / "backend" / ".runtime" / "pipeline_state.json")
    history_window_size: int = 20
    threshold_multiplier: float = 1.5
    latency_p95_multiplier: float = 1.1
    latency_abs_threshold: float = 300.0
    error_rate_abs_threshold: float = 0.05
    zscore_threshold: float = 2.0
    ollama_base_url: str = "http://localhost:11434"
    ollama_model: str = "llama3.2:latest"
    ollama_timeout_seconds: float = 120.0
    ollama_temperature: float = 0.1
    ollama_embedding_model: str = "nomic-embed-text:latest"
    ollama_embedding_timeout_seconds: float = 60.0
    ollama_orchestrator_model: str = "llama3.2:latest"
    ollama_orchestrator_timeout_seconds: float = 120.0
    ollama_orchestrator_temperature: float = 0.0
    vector_search_match_limit: int = 5

    def get_frontend_allowed_origins(self) -> list[str]:
        return [origin.strip() for origin in self.frontend_allowed_origins.split(",") if origin.strip()]

    def to_splunk_config(self) -> SplunkConfig:
        return SplunkConfig(
            base_url=self.splunk_base_url,
            username=self.splunk_username,
            password=self.splunk_password,
            bearer_token=self.splunk_bearer_token,
            owner=self.splunk_owner,
            app=self.splunk_app,
            verify_ssl=self.splunk_verify_ssl,
            timeout_seconds=self.splunk_timeout_seconds,
        )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()