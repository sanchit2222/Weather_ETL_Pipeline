import pytest
from unittest.mock import MagicMock, patch
from datetime import datetime, timezone

from app.services.consumer_service import ConsumerService
from app.models.weather_record import WeatherRecord


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_weather_record(**overrides) -> WeatherRecord:
    """
    Creates a WeatherRecord instance with sensible defaults.
    Pass keyword arguments to override specific fields.
    Used to simulate rows returned from the database.
    """
    record = WeatherRecord(
        id=1,
        event_id="test-event-abc-123",
        fetched_at="2026-02-24T10:00:00+00:00",
        processed_at="2026-02-24T10:00:01+00:00",
        source="openweather",
        city_name="London",
        country_code="GB",
        city_id=2643743,
        latitude=51.5085,
        longitude=-0.1257,
        temperature_c=7.35,
        feels_like_c=5.15,
        temp_min_c=5.85,
        temp_max_c=8.85,
        pressure_hpa=1012,
        humidity_pct=72,
        sea_level_hpa=None,
        ground_level_hpa=None,
        visibility_m=10000,
        wind_speed_ms=4.1,
        wind_direction_deg=230,
        wind_gust_ms=None,
        cloudiness_pct=20,
        rain_1h_mm=None,
        snow_1h_mm=None,
        weather_condition_id=801,
        weather_main="Clouds",
        weather_description="few clouds",
        weather_icon="02d",
        measured_at="2026-02-24T10:00:00+00:00",
        sunrise_at="2026-02-24T06:00:00+00:00",
        sunset_at="2026-02-24T17:00:00+00:00",
        timezone_offset_s=0,
        is_daytime=True,
        heat_index_c=None,
    )
    for key, value in overrides.items():
        setattr(record, key, value)
    return record


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def mock_db():
    """
    Mocks DatabaseClient so no real PostgreSQL connection is needed.
    The session is a MagicMock whose query chain we can configure per test.
    """
    with patch("app.services.consumer_service.DatabaseClient") as mock_cls:
        mock_instance = mock_cls.return_value
        yield mock_instance


@pytest.fixture
def mock_kafka_consumer():
    """Mocks KafkaConsumerClient so no Kafka connection is needed."""
    with patch("app.services.consumer_service.KafkaConsumerClient") as mock_cls:
        mock_cls.return_value._running = True
        yield mock_cls.return_value


@pytest.fixture
def mock_settings():
    """Patches settings so no .env file is needed."""
    mock = MagicMock()
    mock.app_name = "weather-consumer"
    mock.kafka_bootstrap_servers = "localhost:9092"
    mock.kafka_topic_raw = "raw_weather"
    mock.kafka_consumer_group_id = "weather-consumer-group"
    mock.schema_registry_url = "http://localhost:8081"
    mock.db_host = "localhost"
    mock.db_name = "weather_data"

    with patch("app.services.consumer_service.get_settings", return_value=mock):
        yield mock


def setup_mock_session(mock_db, records: list):
    """
    Configures the mock DB session to return a specific list of records
    when a SQLAlchemy query chain (.query().filter().order_by().limit().all())
    is called. Used by multiple tests.
    """
    mock_session = MagicMock()
    mock_query = MagicMock()
    mock_query.order_by.return_value = mock_query
    mock_query.filter.return_value = mock_query
    mock_query.limit.return_value = mock_query
    mock_query.all.return_value = records
    mock_session.query.return_value = mock_query
    mock_db.get_session.return_value.__enter__ = MagicMock(return_value=mock_session)
    mock_db.get_session.return_value.__exit__ = MagicMock(return_value=False)


# ---------------------------------------------------------------------------
# get_latest_records
# ---------------------------------------------------------------------------

class TestGetLatestRecords:

    def test_returns_list_of_dicts(self, mock_db, mock_kafka_consumer, mock_settings):
        """get_latest_records returns a list of dicts, not WeatherRecord objects."""
        setup_mock_session(mock_db, [make_weather_record()])
        service = ConsumerService()
        results = service.get_latest_records(limit=10)
        assert isinstance(results, list)
        assert isinstance(results[0], dict)

    def test_returns_correct_number_of_records(
        self, mock_db, mock_kafka_consumer, mock_settings
    ):
        """Returns as many records as the DB query provides."""
        records = [make_weather_record(id=i, city_name="London") for i in range(5)]
        setup_mock_session(mock_db, records)
        service = ConsumerService()
        results = service.get_latest_records(limit=5)
        assert len(results) == 5

    def test_empty_result_returns_empty_list(
        self, mock_db, mock_kafka_consumer, mock_settings
    ):
        """If no records exist, returns an empty list."""
        setup_mock_session(mock_db, [])
        service = ConsumerService()
        results = service.get_latest_records(limit=10)
        assert results == []

    def test_result_contains_expected_fields(
        self, mock_db, mock_kafka_consumer, mock_settings
    ):
        """Each result dict contains all key weather fields."""
        setup_mock_session(mock_db, [make_weather_record()])
        service = ConsumerService()
        results = service.get_latest_records(limit=1)
        record = results[0]

        assert "city_name" in record
        assert "temperature_c" in record
        assert "humidity_pct" in record
        assert "measured_at" in record
        assert "event_id" in record

    def test_result_values_match_record(
        self, mock_db, mock_kafka_consumer, mock_settings
    ):
        """Values in the result dict match the original WeatherRecord."""
        setup_mock_session(mock_db, [make_weather_record(
            city_name="London",
            temperature_c=7.35,
            humidity_pct=72,
        )])
        service = ConsumerService()
        results = service.get_latest_records(limit=1)
        assert results[0]["city_name"] == "London"
        assert results[0]["temperature_c"] == 7.35
        assert results[0]["humidity_pct"] == 72


# ---------------------------------------------------------------------------
# get_records_by_city
# ---------------------------------------------------------------------------

class TestGetRecordsByCity:

    def test_returns_records_for_city(
        self, mock_db, mock_kafka_consumer, mock_settings
    ):
        """Returns records matching the city name."""
        setup_mock_session(mock_db, [make_weather_record(city_name="Tokyo")])
        service = ConsumerService()
        results = service.get_records_by_city("Tokyo", limit=10)
        assert len(results) == 1
        assert results[0]["city_name"] == "Tokyo"

    def test_returns_empty_list_for_unknown_city(
        self, mock_db, mock_kafka_consumer, mock_settings
    ):
        """Unknown city returns an empty list."""
        setup_mock_session(mock_db, [])
        service = ConsumerService()
        results = service.get_records_by_city("Atlantis", limit=10)
        assert results == []

    def test_multiple_records_returned(
        self, mock_db, mock_kafka_consumer, mock_settings
    ):
        """Multiple records for the same city are all returned."""
        records = [
            make_weather_record(id=1, city_name="Sydney"),
            make_weather_record(id=2, city_name="Sydney"),
            make_weather_record(id=3, city_name="Sydney"),
        ]
        setup_mock_session(mock_db, records)
        service = ConsumerService()
        results = service.get_records_by_city("Sydney", limit=10)
        assert len(results) == 3


# ---------------------------------------------------------------------------
# get_consumer_status
# ---------------------------------------------------------------------------

class TestGetConsumerStatus:

    def test_returns_dict(self, mock_db, mock_kafka_consumer, mock_settings):
        """get_consumer_status returns a dict."""
        mock_db.health_check.return_value = True
        service = ConsumerService()
        status = service.get_consumer_status()
        assert isinstance(status, dict)

    def test_contains_expected_keys(
        self, mock_db, mock_kafka_consumer, mock_settings
    ):
        """Status dict contains all expected keys."""
        mock_db.health_check.return_value = True
        service = ConsumerService()
        status = service.get_consumer_status()

        assert "service" in status
        assert "consumer_running" in status
        assert "database_healthy" in status
        assert "kafka_topic" in status

    def test_database_healthy_true_when_db_up(
        self, mock_db, mock_kafka_consumer, mock_settings
    ):
        """database_healthy is True when health_check passes."""
        mock_db.health_check.return_value = True
        service = ConsumerService()
        status = service.get_consumer_status()
        assert status["database_healthy"] is True

    def test_database_healthy_false_when_db_down(
        self, mock_db, mock_kafka_consumer, mock_settings
    ):
        """database_healthy is False when health_check fails."""
        mock_db.health_check.return_value = False
        service = ConsumerService()
        status = service.get_consumer_status()
        assert status["database_healthy"] is False

    def test_consumer_running_reflects_kafka_state(
        self, mock_db, mock_kafka_consumer, mock_settings
    ):
        """consumer_running reflects the KafkaConsumerClient._running flag."""
        mock_kafka_consumer._running = True
        mock_db.health_check.return_value = True
        service = ConsumerService()
        status = service.get_consumer_status()
        assert status["consumer_running"] is True
