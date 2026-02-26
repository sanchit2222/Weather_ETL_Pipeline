import pytest
from fastapi.testclient import TestClient
from unittest.mock import patch, MagicMock

from app.main import app

client = TestClient(app, raise_server_exceptions=False)

VALID_API_KEY = "test-consumer-api-key-123"


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def mock_settings():
    """
    Patches get_settings() so tests never read the real .env file.
    autouse=True means this runs automatically for every test in this file.
    """
    mock = MagicMock()
    mock.consumer_api_key = VALID_API_KEY
    mock.app_name = "weather-consumer"
    mock.app_env = "test"
    mock.kafka_bootstrap_servers = "localhost:9092"
    mock.kafka_topic_raw = "raw_weather"
    mock.kafka_consumer_group_id = "weather-consumer-group"
    mock.schema_registry_url = "http://localhost:8081"
    mock.db_host = "localhost"
    mock.db_name = "weather_data"

    with patch("app.api.auth.get_settings", return_value=mock), \
         patch("app.api.routes.get_settings", return_value=mock):
        yield mock


@pytest.fixture(autouse=True)
def mock_kafka_consumer():
    """Patches KafkaConsumerClient so tests never connect to Kafka."""
    with patch("app.main.KafkaConsumerClient") as mock_cls:
        mock_cls.return_value.connect.return_value = None
        mock_cls.return_value.stop.return_value = None
        mock_cls.return_value.disconnect.return_value = None
        mock_cls.return_value._running = True
        yield mock_cls


@pytest.fixture(autouse=True)
def mock_db():
    """Patches DatabaseClient so tests never connect to PostgreSQL."""
    with patch("app.main.DatabaseClient") as mock_cls:
        mock_cls.return_value.connect.return_value = None
        mock_cls.return_value.disconnect.return_value = None
        mock_cls.return_value.health_check.return_value = True
        yield mock_cls


# ---------------------------------------------------------------------------
# Missing API key → 401
# ---------------------------------------------------------------------------

class TestMissingApiKey:

    def test_status_no_key_returns_401(self):
        response = client.get("/api/v1/status")
        assert response.status_code == 401

    def test_latest_weather_no_key_returns_401(self):
        response = client.get("/api/v1/weather/latest")
        assert response.status_code == 401

    def test_weather_by_city_no_key_returns_401(self):
        response = client.get("/api/v1/weather/city/London")
        assert response.status_code == 401

    def test_error_message_mentions_missing_header(self):
        response = client.get("/api/v1/weather/latest")
        assert "missing" in response.json()["detail"].lower()


# ---------------------------------------------------------------------------
# Wrong API key → 403
# ---------------------------------------------------------------------------

class TestWrongApiKey:

    def test_status_wrong_key_returns_403(self):
        response = client.get(
            "/api/v1/status",
            headers={"X-API-Key": "wrong-key"},
        )
        assert response.status_code == 403

    def test_latest_weather_wrong_key_returns_403(self):
        response = client.get(
            "/api/v1/weather/latest",
            headers={"X-API-Key": "wrong-key"},
        )
        assert response.status_code == 403

    def test_weather_by_city_wrong_key_returns_403(self):
        response = client.get(
            "/api/v1/weather/city/London",
            headers={"X-API-Key": "wrong-key"},
        )
        assert response.status_code == 403

    def test_error_message_says_invalid(self):
        response = client.get(
            "/api/v1/weather/latest",
            headers={"X-API-Key": "wrong-key"},
        )
        assert "invalid" in response.json()["detail"].lower()


# ---------------------------------------------------------------------------
# Unprotected endpoints
# ---------------------------------------------------------------------------

class TestUnprotectedEndpoints:

    def test_health_requires_no_key(self):
        """GET /health is unprotected."""
        response = client.get("/health")
        assert response.status_code == 200

    def test_health_returns_service_status(self):
        response = client.get("/health")
        body = response.json()
        assert "status" in body
        assert "database" in body


# ---------------------------------------------------------------------------
# Valid API key → request proceeds
# ---------------------------------------------------------------------------

class TestValidApiKey:

    def test_status_with_valid_key_returns_200(self):
        with patch("app.api.routes.ConsumerService") as mock_svc:
            mock_svc.return_value.get_consumer_status.return_value = {
                "service": "weather-consumer",
                "consumer_running": True,
                "database_healthy": True,
            }
            response = client.get(
                "/api/v1/status",
                headers={"X-API-Key": VALID_API_KEY},
            )
        assert response.status_code == 200
