from pydantic_settings import BaseSettings
from functools import lru_cache


class Settings(BaseSettings):
    # App
    app_name: str = "weather-producer"
    app_env: str = "development"
    log_level: str = "INFO"

    # OpenWeather API
    weather_api_key: str
    weather_api_base_url: str = "https://api.openweathermap.org/data/2.5/weather"
    weather_api_timeout_s: int = 10
    # Comma-separated cities to fetch on each scheduled run
    weather_cities: str = "London,New York,Tokyo,Sydney,Cairo"

    # Kafka / Redpanda
    kafka_bootstrap_servers: str = "redpanda:9092"
    kafka_topic_raw: str = "raw_weather"
    kafka_producer_acks: str = "all"
    kafka_producer_retries: int = 3
    kafka_producer_retry_backoff_ms: int = 500

    # Schema Registry - default is HTTP for Docker-internal traffic only
    # Override to https:// in any multi-host or cloud deployment
    schema_registry_url: str = "http://schema-registry:8081"

    # Authentication - callers must supply this in the X-API-Key header
    producer_api_key: str

    # Scheduler - how often to auto-fetch weather (seconds), 0 = disabled
    fetch_interval_s: int = 300

    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"
        case_sensitive = False


@lru_cache
def get_settings() -> Settings:
    # Singleton via lru_cache - reads .env once and caches for the process lifetime
    return Settings()