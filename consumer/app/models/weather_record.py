from datetime import datetime, timezone
from sqlalchemy import (
    Column, Integer, String, Float, Boolean,
    DateTime, Index, UniqueConstraint
)
from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    pass


class WeatherRecord(Base):
    # SQLAlchemy model for weather_records - one row per processed weather observation per city

    __tablename__ = "weather_records"

    # Database-only fields
    id = Column(Integer, primary_key=True, autoincrement=True)
    created_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        comment="When this row was inserted into the database",
    )

    # Traceability
    event_id = Column(String, nullable=False, comment="UUID from the producer, links this row to the raw Kafka message")
    fetched_at = Column(String, nullable=False, comment="ISO 8601 UTC string - when the producer fetched this data")
    processed_at = Column(DateTime(timezone=True), nullable=False, comment="When the consumer transformed this record")
    source = Column(String, nullable=False, comment="External API source e.g. openweather")

    # Location
    city_name = Column(String, nullable=False)
    country_code = Column(String, nullable=False)
    city_id = Column(Integer, nullable=False)
    latitude = Column(Float, nullable=False)
    longitude = Column(Float, nullable=False)

    # Temperature (Celsius)
    temperature_c = Column(Float, nullable=False)
    feels_like_c = Column(Float, nullable=False)
    temp_min_c = Column(Float, nullable=False)
    temp_max_c = Column(Float, nullable=False)

    # Atmosphere
    pressure_hpa = Column(Integer, nullable=False)
    humidity_pct = Column(Integer, nullable=False)
    sea_level_hpa = Column(Integer, nullable=True)
    ground_level_hpa = Column(Integer, nullable=True)
    visibility_m = Column(Integer, nullable=True)

    # Wind
    wind_speed_ms = Column(Float, nullable=False)
    wind_direction_deg = Column(Integer, nullable=True)
    wind_gust_ms = Column(Float, nullable=True)

    # Conditions
    cloudiness_pct = Column(Integer, nullable=False)
    rain_1h_mm = Column(Float, nullable=True)
    snow_1h_mm = Column(Float, nullable=True)

    # Weather condition
    weather_condition_id = Column(Integer, nullable=False)
    weather_main = Column(String, nullable=False)
    weather_description = Column(String, nullable=False)
    weather_icon = Column(String, nullable=False)

    # Timestamps
    measured_at = Column(DateTime(timezone=True), nullable=False, comment="Actual weather measurement time")
    sunrise_at = Column(DateTime(timezone=True), nullable=True)
    sunset_at = Column(DateTime(timezone=True), nullable=True)
    timezone_offset_s = Column(Integer, nullable=False)

    # Derived fields
    is_daytime = Column(Boolean, nullable=True)
    heat_index_c = Column(Float, nullable=True)

    # Indexes make the most common queries fast: by city, by time, by city+time
    __table_args__ = (
        Index("ix_weather_records_city_name", "city_name"),
        Index("ix_weather_records_measured_at", "measured_at"),
        Index("ix_weather_records_city_measured", "city_name", "measured_at"),
        UniqueConstraint("event_id", name="uq_weather_records_event_id"),
    )

    def __repr__(self) -> str:
        return (
            f"<WeatherRecord id={self.id} city={self.city_name} "
            f"temp={self.temperature_c}C measured_at={self.measured_at}>"
        )
