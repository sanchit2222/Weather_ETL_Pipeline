import logging
from sqlalchemy import desc

from app.config.settings import get_settings
from app.services.db_client import DatabaseClient
from app.services.kafka_consumer import KafkaConsumerClient
from app.models.weather_record import WeatherRecord

logger = logging.getLogger(__name__)
settings = get_settings()


class ConsumerService:
    # Provides query methods over weather_records; endpoints call this, not DatabaseClient directly

    def __init__(self):
        self._db = DatabaseClient()
        self._kafka_consumer = KafkaConsumerClient()

    def get_latest_records(self, limit: int = 10) -> list[dict]:
        # Returns the most recently processed records across all cities, newest first
        with self._db.get_session() as session:
            records = (
                session.query(WeatherRecord)
                .order_by(desc(WeatherRecord.measured_at))
                .limit(limit)
                .all()
            )

        logger.debug("Fetched latest records", extra={"count": len(records)})
        return [self._record_to_dict(r) for r in records]

    def get_records_by_city(self, city_name: str, limit: int = 10) -> list[dict]:
        # Returns the most recent records for a specific city; case-insensitive match
        with self._db.get_session() as session:
            records = (
                session.query(WeatherRecord)
                .filter(WeatherRecord.city_name.ilike(city_name))
                .order_by(desc(WeatherRecord.measured_at))
                .limit(limit)
                .all()
            )

        logger.debug(
            "Fetched records by city",
            extra={"city": city_name, "count": len(records)},
        )
        return [self._record_to_dict(r) for r in records]

    def get_consumer_status(self) -> dict:
        # Returns current consumer state - used by the GET /api/v1/status endpoint
        db_healthy = self._db.health_check()

        return {
            "service": settings.app_name,
            "consumer_running": self._kafka_consumer._running,
            "kafka_bootstrap_servers": settings.kafka_bootstrap_servers,
            "kafka_topic": settings.kafka_topic_raw,
            "kafka_consumer_group_id": settings.kafka_consumer_group_id,
            "schema_registry_url": settings.schema_registry_url,
            "database_healthy": db_healthy,
            "db_host": settings.db_host,
            "db_name": settings.db_name,
        }

    @staticmethod
    def _record_to_dict(record: WeatherRecord) -> dict:
        # Converts a SQLAlchemy WeatherRecord instance to a plain dict for JSON serialization
        return {
            "id": record.id,
            "event_id": record.event_id,
            "fetched_at": record.fetched_at,
            "processed_at": record.processed_at.isoformat() if record.processed_at else None,
            "source": record.source,
            "city_name": record.city_name,
            "country_code": record.country_code,
            "city_id": record.city_id,
            "latitude": record.latitude,
            "longitude": record.longitude,
            "temperature_c": record.temperature_c,
            "feels_like_c": record.feels_like_c,
            "temp_min_c": record.temp_min_c,
            "temp_max_c": record.temp_max_c,
            "pressure_hpa": record.pressure_hpa,
            "humidity_pct": record.humidity_pct,
            "sea_level_hpa": record.sea_level_hpa,
            "ground_level_hpa": record.ground_level_hpa,
            "visibility_m": record.visibility_m,
            "wind_speed_ms": record.wind_speed_ms,
            "wind_direction_deg": record.wind_direction_deg,
            "wind_gust_ms": record.wind_gust_ms,
            "cloudiness_pct": record.cloudiness_pct,
            "rain_1h_mm": record.rain_1h_mm,
            "snow_1h_mm": record.snow_1h_mm,
            "weather_condition_id": record.weather_condition_id,
            "weather_main": record.weather_main,
            "weather_description": record.weather_description,
            "weather_icon": record.weather_icon,
            "measured_at": record.measured_at.isoformat() if record.measured_at else None,
            "sunrise_at": record.sunrise_at.isoformat() if record.sunrise_at else None,
            "sunset_at": record.sunset_at.isoformat() if record.sunset_at else None,
            "timezone_offset_s": record.timezone_offset_s,
            "is_daytime": record.is_daytime,
            "heat_index_c": record.heat_index_c,
        }
