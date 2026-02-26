from pydantic_settings import BaseSettings
from functools import lru_cache


class Settings(BaseSettings):
    # App
    app_name: str = "weather-consumer"
    app_env: str = "development"
    log_level: str = "INFO"

    # Kafka / Redpanda
    kafka_bootstrap_servers: str = "redpanda:9092"
    kafka_topic_raw: str = "raw_weather"
    kafka_topic_processed: str = "processed_weather"
    # Kafka tracks our read position under this group ID - change it to re-read from the beginning
    kafka_consumer_group_id: str = "weather-consumer-group"
    # earliest = start from first message ever if no bookmark exists; latest = only new messages
    kafka_auto_offset_reset: str = "earliest"
    kafka_consumer_poll_timeout_s: float = 1.0

    # Schema Registry - default is HTTP for Docker-internal traffic only
    # Override to https:// in any multi-host or cloud deployment
    schema_registry_url: str = "http://schema-registry:8081"

    # Database (PostgreSQL)
    db_host: str = "postgres"
    db_port: int = 5432
    db_name: str = "weather_data"
    db_user: str = "weather_user"
    db_password: str  # no default - must be in .env

    # Authentication - callers must supply this in the X-API-Key header
    consumer_api_key: str  # no default - must be in .env

    @property
    def database_url(self) -> str:
        # Assembles the full PostgreSQL connection URL from individual settings
        return (
            f"postgresql://{self.db_user}:{self.db_password}"
            f"@{self.db_host}:{self.db_port}/{self.db_name}"
        )

    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"
        case_sensitive = False


@lru_cache
def get_settings() -> Settings:
    # Singleton via lru_cache - reads .env once and caches for the process lifetime
    return Settings()
