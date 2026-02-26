import pytest
from datetime import datetime, timezone
from unittest.mock import patch

from app.services.transformer import Transformer
from app.models.weather_record import WeatherRecord


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def raw_message():
    """
    A complete raw weather message dict matching the weather_raw.avsc schema.
    Represents a message deserialized from the raw_weather Kafka topic.
    Used as the base for most transformer tests.
    """
    return {
        "event_id": "test-event-123",
        "fetched_at": "2026-02-24T10:00:00+00:00",
        "source": "openweather",

        "coord_lon": -0.1257,
        "coord_lat": 51.5085,
        "city_name": "London",
        "city_id": 2643743,

        "weather_id": 801,
        "weather_main": "Clouds",
        "weather_description": "few clouds",
        "weather_icon": "02d",

        "base": "stations",
        "main_temp": 280.5,        # 7.35°C
        "main_feels_like": 278.3,  # 5.15°C
        "main_temp_min": 279.0,    # 5.85°C
        "main_temp_max": 282.0,    # 8.85°C
        "main_pressure": 1012,
        "main_humidity": 72,
        "main_sea_level": None,
        "main_grnd_level": None,

        "visibility": 10000,
        "wind_speed": 4.1,
        "wind_deg": 230,
        "wind_gust": None,

        "clouds_all": 20,
        "rain_1h": None,
        "snow_1h": None,

        "dt": 1740391200,           # 2026-02-24T10:00:00Z
        "timezone": 0,
        "sys_country": "GB",
        "sys_sunrise": 1740376800,  # 2026-02-24T06:00:00Z
        "sys_sunset": 1740416400,   # 2026-02-24T17:00:00Z

        "cod": 200,
        "raw_payload": '{"name": "London"}',
    }


@pytest.fixture
def transformer():
    return Transformer()


# ---------------------------------------------------------------------------
# _kelvin_to_celsius
# ---------------------------------------------------------------------------

class TestKelvinToCelsius:

    def test_freezing_point(self):
        """273.15K is exactly 0°C."""
        result = Transformer._kelvin_to_celsius(273.15)
        assert result == 0.0

    def test_boiling_point(self):
        """373.15K is exactly 100°C."""
        result = Transformer._kelvin_to_celsius(373.15)
        assert result == 100.0

    def test_typical_london_temp(self):
        """280.5K = 7.35°C."""
        result = Transformer._kelvin_to_celsius(280.5)
        assert result == 7.35

    def test_result_is_rounded_to_2dp(self):
        """Result is always rounded to 2 decimal places."""
        result = Transformer._kelvin_to_celsius(300.123456)
        assert result == 26.97


# ---------------------------------------------------------------------------
# _unix_to_iso
# ---------------------------------------------------------------------------

class TestUnixToIso:

    def test_known_timestamp(self):
        """1740391200 = 2026-02-24T10:00:00+00:00"""
        result = Transformer._unix_to_iso(1740391200)
        assert "2026-02-24" in result
        assert "10:00:00" in result

    def test_result_is_utc(self):
        """Result must always be UTC (+00:00)."""
        result = Transformer._unix_to_iso(1740391200)
        assert "+00:00" in result

    def test_result_is_string(self):
        result = Transformer._unix_to_iso(1740391200)
        assert isinstance(result, str)


# ---------------------------------------------------------------------------
# _derive_is_daytime
# ---------------------------------------------------------------------------

class TestDeriveIsDaytime:

    def test_daytime(self):
        """dt between sunrise and sunset → True."""
        result = Transformer._derive_is_daytime(
            dt=1740391200,       # 10:00 UTC
            sunrise=1740376800,  # 06:00 UTC
            sunset=1740416400,   # 17:00 UTC
        )
        assert result is True

    def test_nighttime(self):
        """dt before sunrise → False."""
        result = Transformer._derive_is_daytime(
            dt=1740370000,       # 04:00 UTC - before sunrise
            sunrise=1740376800,  # 06:00 UTC
            sunset=1740416400,   # 17:00 UTC
        )
        assert result is False

    def test_after_sunset(self):
        """dt after sunset → False."""
        result = Transformer._derive_is_daytime(
            dt=1740420000,       # 18:00 UTC - after sunset
            sunrise=1740376800,
            sunset=1740416400,
        )
        assert result is False

    def test_sunrise_none_returns_none(self):
        """If sunrise is None, result is None."""
        result = Transformer._derive_is_daytime(
            dt=1740391200,
            sunrise=None,
            sunset=1740416400,
        )
        assert result is None

    def test_sunset_none_returns_none(self):
        """If sunset is None, result is None."""
        result = Transformer._derive_is_daytime(
            dt=1740391200,
            sunrise=1740376800,
            sunset=None,
        )
        assert result is None

    def test_both_none_returns_none(self):
        """If both sunrise and sunset are None, result is None."""
        result = Transformer._derive_is_daytime(
            dt=1740391200,
            sunrise=None,
            sunset=None,
        )
        assert result is None


# ---------------------------------------------------------------------------
# _derive_heat_index
# ---------------------------------------------------------------------------

class TestDeriveHeatIndex:

    def test_below_temp_threshold_returns_none(self):
        """Below 27°C heat index is not meaningful."""
        result = Transformer._derive_heat_index(temperature_c=25.0, humidity_pct=80)
        assert result is None

    def test_below_humidity_threshold_returns_none(self):
        """Below 40% humidity heat index is not meaningful."""
        result = Transformer._derive_heat_index(temperature_c=35.0, humidity_pct=30)
        assert result is None

    def test_above_thresholds_returns_float(self):
        """Above both thresholds, returns a float."""
        result = Transformer._derive_heat_index(temperature_c=35.0, humidity_pct=70)
        assert isinstance(result, float)

    def test_heat_index_higher_than_temperature(self):
        """Heat index should feel hotter than actual temp at high humidity."""
        result = Transformer._derive_heat_index(temperature_c=35.0, humidity_pct=90)
        assert result > 35.0

    def test_result_rounded_to_2dp(self):
        """Result is rounded to 2 decimal places."""
        result = Transformer._derive_heat_index(temperature_c=35.0, humidity_pct=70)
        assert result == round(result, 2)

    def test_exactly_at_threshold(self):
        """Exactly at both thresholds should return a value."""
        result = Transformer._derive_heat_index(
            temperature_c=27.0,
            humidity_pct=40,
        )
        assert result is not None


# ---------------------------------------------------------------------------
# transform() - full integration of all steps
# ---------------------------------------------------------------------------

class TestTransform:

    def test_returns_weather_record(self, transformer, raw_message):
        """transform() returns a WeatherRecord instance."""
        record = transformer.transform(raw_message)
        assert isinstance(record, WeatherRecord)

    def test_temperatures_converted_to_celsius(self, transformer, raw_message):
        """All temperature fields are converted from Kelvin to Celsius."""
        record = transformer.transform(raw_message)
        assert record.temperature_c == Transformer._kelvin_to_celsius(raw_message["main_temp"])
        assert record.feels_like_c == Transformer._kelvin_to_celsius(raw_message["main_feels_like"])
        assert record.temp_min_c == Transformer._kelvin_to_celsius(raw_message["main_temp_min"])
        assert record.temp_max_c == Transformer._kelvin_to_celsius(raw_message["main_temp_max"])

    def test_traceability_fields_carried_over(self, transformer, raw_message):
        """event_id, fetched_at, source are carried from the raw message."""
        record = transformer.transform(raw_message)
        assert record.event_id == raw_message["event_id"]
        assert record.fetched_at == raw_message["fetched_at"]
        assert record.source == raw_message["source"]

    def test_processed_at_is_set(self, transformer, raw_message):
        """processed_at is set by the transformer to current UTC time."""
        record = transformer.transform(raw_message)
        assert record.processed_at is not None
        assert "+00:00" in record.processed_at

    def test_location_fields(self, transformer, raw_message):
        """Location fields are mapped correctly."""
        record = transformer.transform(raw_message)
        assert record.city_name == "London"
        assert record.country_code == "GB"
        assert record.latitude == raw_message["coord_lat"]
        assert record.longitude == raw_message["coord_lon"]

    def test_is_daytime_derived(self, transformer, raw_message):
        """is_daytime is derived from dt vs sunrise/sunset."""
        record = transformer.transform(raw_message)
        # dt=10:00, sunrise=06:00, sunset=17:00 → daytime
        assert record.is_daytime is True

    def test_optional_fields_none_when_absent(self, transformer, raw_message):
        """Optional fields that are None in the raw message stay None."""
        record = transformer.transform(raw_message)
        assert record.rain_1h_mm is None
        assert record.snow_1h_mm is None
        assert record.wind_gust_ms is None

    def test_heat_index_none_for_cold_weather(self, transformer, raw_message):
        """London at 7.35°C - heat index should be None."""
        record = transformer.transform(raw_message)
        assert record.heat_index_c is None

    def test_heat_index_calculated_for_hot_humid_weather(self, transformer, raw_message):
        """Hot humid weather should produce a heat index value."""
        raw_message["main_temp"] = 308.15   # 35°C
        raw_message["main_humidity"] = 80
        record = transformer.transform(raw_message)
        assert record.heat_index_c is not None
        assert record.heat_index_c > 35.0