import pytest
from fastapi.testclient import TestClient
from unittest.mock import patch, MagicMock

from app.main import app


# ---------------------------------------------------------------------------
# TestClient setup
# ---------------------------------------------------------------------------
# TestClient runs the FastAPI app in-process - no real HTTP server needed.
# Requests go through the full middleware and routing stack, including
# our verify_api_key dependency.

client = TestClient(app, raise_server_exceptions=False)

VALID_API_KEY = "test-producer-api-key-123"


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def mock_settings():
    """
    Patches get_settings() so tests never read the real .env file.
    autouse=True means this fixture runs for every test in this file
    without needing to declare it explicitly.
    """
    mock = MagicMock()
    mock.producer_api_key = VALID_API_KEY
    mock.app_name = "weather-producer"
    mock.app_env = "test"
    mock.kafka_bootstrap_servers = "localhost:9092"
    mock.kafka_topic_raw = "raw_weather"
    mock.schema_registry_url = "http://localhost:8081"
    mock.weather_cities = "London,Tokyo"
    mock.fetch_interval_s = 0  # disable scheduler during tests

    with patch("app.api.auth.get_settings", return_value=mock), \
         patch("app.api.routes.get_settings", return_value=mock), \
         patch("app.config.settings.get_settings", return_value=mock):
        yield mock


@pytest.fixture(autouse=True)
def mock_kafka_producer():
    """
    Patches KafkaProducerClient so tests never try to connect to Kafka.
    """
    with patch("app.main.KafkaProducerClient") as mock_producer:
        mock_producer.return_value.connect.return_value = None
        mock_producer.return_value.disconnect.return_value = None
        yield mock_producer


# ---------------------------------------------------------------------------
# Missing API key → 401
# ---------------------------------------------------------------------------

class TestMissingApiKey:

    def test_fetch_weather_no_key_returns_401(self):
        """POST /api/v1/fetch-weather with no X-API-Key header → 401."""
        response = client.post(
            "/api/v1/fetch-weather",
            json={"city": "London"},
        )
        assert response.status_code == 401

    def test_fetch_all_no_key_returns_401(self):
        """POST /api/v1/fetch-all with no X-API-Key header → 401."""
        response = client.post("/api/v1/fetch-all")
        assert response.status_code == 401

    def test_status_no_key_returns_401(self):
        """GET /api/v1/status with no X-API-Key header → 401."""
        response = client.get("/api/v1/status")
        assert response.status_code == 401

    def test_error_message_mentions_missing_header(self):
        """401 response body explains what's missing."""
        response = client.post(
            "/api/v1/fetch-weather",
            json={"city": "London"},
        )
        assert "missing" in response.json()["detail"].lower()


# ---------------------------------------------------------------------------
# Wrong API key → 403
# ---------------------------------------------------------------------------

class TestWrongApiKey:

    def test_fetch_weather_wrong_key_returns_403(self):
        """POST /api/v1/fetch-weather with wrong X-API-Key → 403."""
        response = client.post(
            "/api/v1/fetch-weather",
            json={"city": "London"},
            headers={"X-API-Key": "wrong-key"},
        )
        assert response.status_code == 403

    def test_fetch_all_wrong_key_returns_403(self):
        response = client.post(
            "/api/v1/fetch-all",
            headers={"X-API-Key": "wrong-key"},
        )
        assert response.status_code == 403

    def test_status_wrong_key_returns_403(self):
        response = client.get(
            "/api/v1/status",
            headers={"X-API-Key": "wrong-key"},
        )
        assert response.status_code == 403

    def test_error_message_says_invalid(self):
        """403 response body explains the key is invalid."""
        response = client.post(
            "/api/v1/fetch-weather",
            json={"city": "London"},
            headers={"X-API-Key": "wrong-key"},
        )
        assert "invalid" in response.json()["detail"].lower()


# ---------------------------------------------------------------------------
# Correct API key → request proceeds
# ---------------------------------------------------------------------------

class TestValidApiKey:

    def test_health_check_requires_no_key(self):
        """GET /health is unprotected - no key needed."""
        response = client.get("/health")
        assert response.status_code == 200

    def test_status_with_valid_key_returns_200(self):
        """GET /api/v1/status with correct key → 200."""
        response = client.get(
            "/api/v1/status",
            headers={"X-API-Key": VALID_API_KEY},
        )
        assert response.status_code == 200

    def test_valid_key_passes_through_to_handler(self):
        """With valid key, the endpoint handler runs and returns expected fields."""
        response = client.get(
            "/api/v1/status",
            headers={"X-API-Key": VALID_API_KEY},
        )
        body = response.json()
        assert "kafka_topic" in body
        assert "configured_cities" in body
