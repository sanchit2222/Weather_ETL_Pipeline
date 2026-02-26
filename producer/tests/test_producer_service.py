import pytest
from unittest.mock import AsyncMock, MagicMock, patch

from app.services.producer_service import ProducerService
from app.services.openweather_client import WeatherAPIError


# ---------------------------------------------------------------------------
# Sample data
# ---------------------------------------------------------------------------

SAMPLE_API_RESPONSE = {
    "coord": {"lon": -0.1257, "lat": 51.5085},
    "weather": [
        {"id": 801, "main": "Clouds", "description": "few clouds", "icon": "02d"}
    ],
    "base": "stations",
    "main": {
        "temp": 280.5,
        "feels_like": 278.3,
        "temp_min": 279.0,
        "temp_max": 282.0,
        "pressure": 1012,
        "humidity": 72,
    },
    "visibility": 10000,
    "wind": {"speed": 4.1, "deg": 230},
    "clouds": {"all": 20},
    "dt": 1740391200,
    "sys": {
        "country": "GB",
        "sunrise": 1740376800,
        "sunset": 1740416400,
    },
    "timezone": 0,
    "id": 2643743,
    "name": "London",
    "cod": 200,
}


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def mock_weather_client():
    """
    Mocks WeatherClient.fetch() to return a known API response dict
    without making a real HTTP request.
    """
    with patch("app.services.producer_service.WeatherClient") as mock_cls:
        mock_instance = mock_cls.return_value
        mock_instance.fetch = AsyncMock(return_value=SAMPLE_API_RESPONSE)
        yield mock_instance


@pytest.fixture
def mock_kafka_producer():
    """
    Mocks KafkaProducerClient.publish() to do nothing
    without connecting to a real Kafka broker.
    """
    with patch("app.services.producer_service.KafkaProducerClient") as mock_cls:
        mock_instance = mock_cls.return_value
        mock_instance.publish = MagicMock(return_value=None)
        yield mock_instance


@pytest.fixture
def mock_settings():
    """Patches settings so no .env file is needed."""
    mock = MagicMock()
    mock.kafka_topic_raw = "raw_weather"
    mock.weather_cities = "London,Tokyo,Sydney"

    with patch("app.services.producer_service.get_settings", return_value=mock):
        yield mock


# ---------------------------------------------------------------------------
# fetch_and_publish - success path
# ---------------------------------------------------------------------------

class TestFetchAndPublish:

    @pytest.mark.asyncio
    async def test_returns_summary_dict(
        self, mock_weather_client, mock_kafka_producer, mock_settings
    ):
        """fetch_and_publish returns a summary dict on success."""
        service = ProducerService()
        result = await service.fetch_and_publish("London")

        assert isinstance(result, dict)
        assert result["city"] == "London"
        assert result["status"] == "published"

    @pytest.mark.asyncio
    async def test_event_id_in_result(
        self, mock_weather_client, mock_kafka_producer, mock_settings
    ):
        """Result contains a non-empty event_id."""
        service = ProducerService()
        result = await service.fetch_and_publish("London")
        assert "event_id" in result
        assert len(result["event_id"]) == 36  # UUID format

    @pytest.mark.asyncio
    async def test_fetched_at_in_result(
        self, mock_weather_client, mock_kafka_producer, mock_settings
    ):
        """Result contains a fetched_at timestamp."""
        service = ProducerService()
        result = await service.fetch_and_publish("London")
        assert "fetched_at" in result
        assert "+00:00" in result["fetched_at"]

    @pytest.mark.asyncio
    async def test_weather_client_called_with_city(
        self, mock_weather_client, mock_kafka_producer, mock_settings
    ):
        """WeatherClient.fetch is called with the correct city name."""
        service = ProducerService()
        await service.fetch_and_publish("London")
        mock_weather_client.fetch.assert_called_once_with("London")

    @pytest.mark.asyncio
    async def test_kafka_publish_called_once(
        self, mock_weather_client, mock_kafka_producer, mock_settings
    ):
        """KafkaProducerClient.publish is called exactly once per fetch."""
        service = ProducerService()
        await service.fetch_and_publish("London")
        mock_kafka_producer.publish.assert_called_once()

    @pytest.mark.asyncio
    async def test_kafka_topic_in_result(
        self, mock_weather_client, mock_kafka_producer, mock_settings
    ):
        """Result includes the kafka topic name."""
        service = ProducerService()
        result = await service.fetch_and_publish("London")
        assert result["kafka_topic"] == "raw_weather"


# ---------------------------------------------------------------------------
# fetch_and_publish - error paths
# ---------------------------------------------------------------------------

class TestFetchAndPublishErrors:

    @pytest.mark.asyncio
    async def test_raises_weather_api_error_on_404(
        self, mock_kafka_producer, mock_settings
    ):
        """WeatherAPIError from the client propagates up to the caller."""
        with patch("app.services.producer_service.WeatherClient") as mock_cls:
            mock_cls.return_value.fetch = AsyncMock(
                side_effect=WeatherAPIError("City not found: 'Fakecity'", status_code=404)
            )
            service = ProducerService()
            with pytest.raises(WeatherAPIError) as exc_info:
                await service.fetch_and_publish("Fakecity")

            assert exc_info.value.status_code == 404

    @pytest.mark.asyncio
    async def test_kafka_not_called_when_fetch_fails(
        self, mock_kafka_producer, mock_settings
    ):
        """If fetch fails, Kafka publish is never called."""
        with patch("app.services.producer_service.WeatherClient") as mock_cls:
            mock_cls.return_value.fetch = AsyncMock(
                side_effect=WeatherAPIError("Bad API key", status_code=401)
            )
            service = ProducerService()

            with pytest.raises(WeatherAPIError):
                await service.fetch_and_publish("London")

            mock_kafka_producer.publish.assert_not_called()


# ---------------------------------------------------------------------------
# fetch_and_publish_all
# ---------------------------------------------------------------------------

class TestFetchAndPublishAll:

    @pytest.mark.asyncio
    async def test_returns_result_for_each_city(
        self, mock_weather_client, mock_kafka_producer, mock_settings
    ):
        """Returns one result dict per configured city."""
        service = ProducerService()
        results = await service.fetch_and_publish_all()
        # mock_settings.weather_cities = "London,Tokyo,Sydney" → 3 cities
        assert len(results) == 3

    @pytest.mark.asyncio
    async def test_all_results_published(
        self, mock_weather_client, mock_kafka_producer, mock_settings
    ):
        """All cities are published successfully."""
        service = ProducerService()
        results = await service.fetch_and_publish_all()
        assert all(r["status"] == "published" for r in results)

    @pytest.mark.asyncio
    async def test_failed_city_does_not_stop_others(
        self, mock_kafka_producer, mock_settings
    ):
        """
        If one city fails, the others are still processed.
        London fails, Tokyo and Sydney should still succeed.
        """
        call_count = 0

        async def fetch_side_effect(city):
            nonlocal call_count
            call_count += 1
            if city == "London":
                raise WeatherAPIError("City not found", status_code=404)
            return SAMPLE_API_RESPONSE

        with patch("app.services.producer_service.WeatherClient") as mock_cls:
            mock_cls.return_value.fetch = AsyncMock(side_effect=fetch_side_effect)
            service = ProducerService()
            results = await service.fetch_and_publish_all()

        failed = [r for r in results if r["status"] == "failed"]
        published = [r for r in results if r["status"] == "published"]

        assert len(failed) == 1
        assert failed[0]["city"] == "London"
        assert len(published) == 2

    @pytest.mark.asyncio
    async def test_failed_result_contains_error_message(
        self, mock_kafka_producer, mock_settings
    ):
        """A failed result includes an error field explaining what went wrong."""
        with patch("app.services.producer_service.WeatherClient") as mock_cls:
            mock_cls.return_value.fetch = AsyncMock(
                side_effect=WeatherAPIError("City not found", status_code=404)
            )
            service = ProducerService()
            results = await service.fetch_and_publish_all()

        assert all("error" in r for r in results if r["status"] == "failed")
