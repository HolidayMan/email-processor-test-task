"""Application settings."""

from functools import lru_cache
from pathlib import Path
from urllib.parse import quote_plus

from pydantic_settings import BaseSettings, SettingsConfigDict

from src.enums import KafkaAutoOffsetReset, LLMProvider


class AppSettings(BaseSettings):
    """Runtime configuration loaded from the environment."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        populate_by_name=True,
    )

    POSTGRES_HOST: str
    POSTGRES_PORT: int
    POSTGRES_DB: str
    POSTGRES_USER: str
    POSTGRES_PASSWORD: str

    KAFKA_BOOTSTRAP_SERVERS: str
    KAFKA_INPUT_TOPIC: str
    KAFKA_SUMMARY_TOPIC: str
    KAFKA_CLASSIFICATION_TOPIC: str
    KAFKA_CONSUMER_GROUP: str
    KAFKA_AUTO_OFFSET_RESET: KafkaAutoOffsetReset
    KAFKA_MAX_POLL_RECORDS: int
    KAFKA_POLL_TIMEOUT_MS: int
    KAFKA_PUBLISH_TIMEOUT_SECONDS: int
    KAFKA_TOPIC_PARTITIONS: int

    BLOB_ROOT: str

    LLM_PROVIDER: LLMProvider = LLMProvider.OPENAI
    OPENAI_API_KEY: str
    OPENAI_MODEL: str
    OPENAI_BASE_URL: str | None
    OPENAI_TIMEOUT_SECONDS: float

    LOG_LEVEL: str

    @property
    def postgres_url(self) -> str:
        """Build a PostgreSQL URL for psycopg2."""
        user = quote_plus(self.POSTGRES_USER)
        password = quote_plus(self.POSTGRES_PASSWORD)
        database = quote_plus(self.POSTGRES_DB)
        return f"postgresql://{user}:{password}@{self.POSTGRES_HOST}:{self.POSTGRES_PORT}/{database}"

    @property
    def kafka_bootstrap_servers_list(self) -> list[str]:
        """Return Kafka bootstrap servers as a list."""
        return [server.strip() for server in self.KAFKA_BOOTSTRAP_SERVERS.split(",") if server.strip()]

    @property
    def blob_root_path(self) -> Path:
        """Return the resolved blob root path."""
        return Path(self.BLOB_ROOT).resolve()

    @property
    def resolved_openai_base_url(self) -> str | None:
        """Normalize an empty OpenAI base URL to None."""
        return self.OPENAI_BASE_URL or None


@lru_cache(maxsize=1)
def get_settings() -> AppSettings:
    """Return cached application settings."""
    return AppSettings()
