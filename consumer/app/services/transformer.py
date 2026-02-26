import logging
from datetime import datetime, timezone

from app.models.weather_record import WeatherRecord

logger = logging.getLogger(__name__)

KELVIN_OFFSET = 273.15

# Heat index is only meaningful above these thresholds
HEAT_INDEX_MIN_TEMP_C = 27.0
HEAT_INDEX_MIN_HUMIDITY = 40


class Transformer:
    # Converts a raw Kafka message dict into a WeatherRecord ready for the database

    def transform(self, raw: dict) -> WeatherRecord:
        # Converts temperatures, timestamps, and derives is_daytime and heat_index
        logger.debug(
            "Transforming raw message",
            extra={"event_id": raw.get("event_id"), "city": raw.get("city_name")},
        )

        temperature_c = self._kelvin_to_celsius(raw["main_temp"])
        feels_like_c = self._kelvin_to_celsius(raw["main_feels_like"])
        temp_min_c = self._kelvin_to_celsius(raw["main_temp_min"])
        temp_max_c = self._kelvin_to_celsius(raw["main_temp_max"])

        measured_at = self._unix_to_datetime(raw["dt"])
        sunrise_at = self._unix_to_datetime(raw["sys_sunrise"]) if raw.get("sys_sunrise") else None
        sunset_at = self._unix_to_datetime(raw["sys_sunset"]) if raw.get("sys_sunset") else None

        is_daytime = self._derive_is_daytime(
            dt=raw["dt"],
            sunrise=raw.get("sys_sunrise"),
            sunset=raw.get("sys_sunset"),
        )

        heat_index_c = self._derive_heat_index(
            temperature_c=temperature_c,
            humidity_pct=raw["main_humidity"],
        )

        return WeatherRecord(
            event_id=raw["event_id"],
            fetched_at=raw["fetched_at"],
            processed_at=datetime.now(timezone.utc),
            source=raw["source"],

            city_name=raw["city_name"],
            country_code=raw["sys_country"],
            city_id=raw["city_id"],
            latitude=raw["coord_lat"],
            longitude=raw["coord_lon"],

            temperature_c=temperature_c,
            feels_like_c=feels_like_c,
            temp_min_c=temp_min_c,
            temp_max_c=temp_max_c,

            pressure_hpa=raw["main_pressure"],
            humidity_pct=raw["main_humidity"],
            sea_level_hpa=raw.get("main_sea_level"),
            ground_level_hpa=raw.get("main_grnd_level"),
            visibility_m=raw.get("visibility"),

            wind_speed_ms=raw["wind_speed"],
            wind_direction_deg=raw.get("wind_deg"),
            wind_gust_ms=raw.get("wind_gust"),

            cloudiness_pct=raw["clouds_all"],
            rain_1h_mm=raw.get("rain_1h"),
            snow_1h_mm=raw.get("snow_1h"),

            weather_condition_id=raw["weather_id"],
            weather_main=raw["weather_main"],
            weather_description=raw["weather_description"],
            weather_icon=raw["weather_icon"],

            measured_at=measured_at,
            sunrise_at=sunrise_at,
            sunset_at=sunset_at,
            timezone_offset_s=raw["timezone"],

            is_daytime=is_daytime,
            heat_index_c=heat_index_c,
        )

    @staticmethod
    def _kelvin_to_celsius(kelvin: float) -> float:
        # Subtracts 273.15 and rounds to 2 decimal places
        return round(kelvin - KELVIN_OFFSET, 2)

    @staticmethod
    def _unix_to_datetime(unix_timestamp: int) -> datetime:
        # Converts a Unix UTC timestamp to a timezone-aware datetime object
        return datetime.fromtimestamp(unix_timestamp, tz=timezone.utc)

    @staticmethod
    def _derive_is_daytime(
        dt: int,
        sunrise: int | None,
        sunset: int | None,
    ) -> bool | None:
        # Returns True if measurement time is between sunrise and sunset; None if either is missing
        if sunrise is None or sunset is None:
            return None
        return sunrise <= dt <= sunset

    @staticmethod
    def _derive_heat_index(temperature_c: float, humidity_pct: int) -> float | None:
        # Rothfusz regression - only meaningful above 27C and 40% humidity, returns None otherwise
        if temperature_c < HEAT_INDEX_MIN_TEMP_C or humidity_pct < HEAT_INDEX_MIN_HUMIDITY:
            return None

        T = temperature_c
        R = humidity_pct

        heat_index = (
            -8.78469475556
            + 1.61139411 * T
            + 2.338548839 * R
            - 0.14611605 * T * R
            - 0.01230809 * T ** 2
            - 0.01642482 * R ** 2
            + 0.00221173 * T ** 2 * R
            + 0.00072546 * T * R ** 2
            - 0.00000358 * T ** 2 * R ** 2
        )

        return round(heat_index, 2)
