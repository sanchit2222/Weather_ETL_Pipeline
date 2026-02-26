import pytest
from pydantic import ValidationError

from app.schemas.openweather import (
    WeatherAPIResponse,
    WeatherRawMessage,
    CoordModel,
    MainModel,
    WindModel,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def valid_api_response():
    """
    A complete, valid OpenWeather API response dict.
    Matches exactly what WeatherClient.fetch() returns for a successful call.
    """
    return {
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
            "type": 1,
            "id": 1414,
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
# WeatherAPIResponse - valid inputs
# ---------------------------------------------------------------------------

class TestWeatherAPIResponseValid:

    def test_parses_complete_response(self, valid_api_response):
        """A complete valid response parses without errors."""
        response = WeatherAPIResponse(**valid_api_response)
        assert response.name == "London"
        assert response.cod == 200

    def test_coord_parsed_correctly(self, valid_api_response):
        response = WeatherAPIResponse(**valid_api_response)
        assert response.coord.lon == -0.1257
        assert response.coord.lat == 51.5085

    def test_weather_array_parsed(self, valid_api_response):
        """weather field is a list - first item is accessible."""
        response = WeatherAPIResponse(**valid_api_response)
        assert len(response.weather) == 1
        assert response.weather[0].main == "Clouds"
        assert response.weather[0].id == 801

    def test_main_fields_parsed(self, valid_api_response):
        response = WeatherAPIResponse(**valid_api_response)
        assert response.main.temp == 280.5
        assert response.main.humidity == 72

    def test_optional_rain_absent(self, valid_api_response):
        """rain field absent → None."""
        response = WeatherAPIResponse(**valid_api_response)
        assert response.rain is None

    def test_optional_snow_absent(self, valid_api_response):
        """snow field absent → None."""
        response = WeatherAPIResponse(**valid_api_response)
        assert response.snow is None

    def test_optional_wind_gust_absent(self, valid_api_response):
        """wind.gust absent → None on WindModel."""
        response = WeatherAPIResponse(**valid_api_response)
        assert response.wind.gust is None

    def test_optional_sea_level_absent(self, valid_api_response):
        """main.sea_level absent → None."""
        response = WeatherAPIResponse(**valid_api_response)
        assert response.main.sea_level is None

    def test_rain_field_parsed_when_present(self, valid_api_response):
        """rain.1h is aliased to one_hour."""
        valid_api_response["rain"] = {"1h": 2.5}
        response = WeatherAPIResponse(**valid_api_response)
        assert response.rain is not None
        assert response.rain.one_hour == 2.5

    def test_snow_field_parsed_when_present(self, valid_api_response):
        """snow.1h is aliased to one_hour."""
        valid_api_response["snow"] = {"1h": 1.2}
        response = WeatherAPIResponse(**valid_api_response)
        assert response.snow is not None
        assert response.snow.one_hour == 1.2

    def test_wind_gust_parsed_when_present(self, valid_api_response):
        valid_api_response["wind"]["gust"] = 6.2
        response = WeatherAPIResponse(**valid_api_response)
        assert response.wind.gust == 6.2


# ---------------------------------------------------------------------------
# WeatherAPIResponse - invalid inputs
# ---------------------------------------------------------------------------

class TestWeatherAPIResponseInvalid:

    def test_missing_coord_raises(self, valid_api_response):
        """coord is required - missing it raises ValidationError."""
        del valid_api_response["coord"]
        with pytest.raises(ValidationError):
            WeatherAPIResponse(**valid_api_response)

    def test_missing_main_raises(self, valid_api_response):
        """main is required."""
        del valid_api_response["main"]
        with pytest.raises(ValidationError):
            WeatherAPIResponse(**valid_api_response)

    def test_missing_weather_raises(self, valid_api_response):
        """weather is required."""
        del valid_api_response["weather"]
        with pytest.raises(ValidationError):
            WeatherAPIResponse(**valid_api_response)

    def test_wrong_type_for_temp_raises(self, valid_api_response):
        """main.temp must be a float - passing a string raises ValidationError."""
        valid_api_response["main"]["temp"] = "not-a-number"
        with pytest.raises(ValidationError):
            WeatherAPIResponse(**valid_api_response)

    def test_wrong_type_for_humidity_raises(self, valid_api_response):
        """main.humidity must be an int."""
        valid_api_response["main"]["humidity"] = "high"
        with pytest.raises(ValidationError):
            WeatherAPIResponse(**valid_api_response)

    def test_missing_city_name_raises(self, valid_api_response):
        """name (city name) is required."""
        del valid_api_response["name"]
        with pytest.raises(ValidationError):
            WeatherAPIResponse(**valid_api_response)


# ---------------------------------------------------------------------------
# WeatherRawMessage.from_api_response - mapping and enrichment
# ---------------------------------------------------------------------------

class TestWeatherRawMessage:

    def test_from_api_response_returns_message(self, valid_api_response):
        """from_api_response() returns a WeatherRawMessage instance."""
        response = WeatherAPIResponse(**valid_api_response)
        message = WeatherRawMessage.from_api_response(
            response=response,
            raw_payload='{"name": "London"}',
        )
        assert isinstance(message, WeatherRawMessage)

    def test_event_id_is_generated(self, valid_api_response):
        """event_id is a non-empty UUID string."""
        response = WeatherAPIResponse(**valid_api_response)
        message = WeatherRawMessage.from_api_response(response, "{}")
        assert message.event_id is not None
        assert len(message.event_id) == 36  # UUID format: 8-4-4-4-12

    def test_fetched_at_is_utc_iso(self, valid_api_response):
        """fetched_at is an ISO 8601 UTC string."""
        response = WeatherAPIResponse(**valid_api_response)
        message = WeatherRawMessage.from_api_response(response, "{}")
        assert "+00:00" in message.fetched_at

    def test_source_is_openweather(self, valid_api_response):
        response = WeatherAPIResponse(**valid_api_response)
        message = WeatherRawMessage.from_api_response(response, "{}")
        assert message.source == "openweather"

    def test_city_name_mapped(self, valid_api_response):
        response = WeatherAPIResponse(**valid_api_response)
        message = WeatherRawMessage.from_api_response(response, "{}")
        assert message.city_name == "London"

    def test_raw_payload_stored(self, valid_api_response):
        """raw_payload string is stored as-is."""
        raw = '{"name": "London", "cod": 200}'
        response = WeatherAPIResponse(**valid_api_response)
        message = WeatherRawMessage.from_api_response(response, raw)
        assert message.raw_payload == raw

    def test_weather_condition_from_first_element(self, valid_api_response):
        """weather[0] is used for condition fields."""
        response = WeatherAPIResponse(**valid_api_response)
        message = WeatherRawMessage.from_api_response(response, "{}")
        assert message.weather_id == 801
        assert message.weather_main == "Clouds"

    def test_two_messages_have_different_event_ids(self, valid_api_response):
        """Each call generates a unique event_id."""
        response = WeatherAPIResponse(**valid_api_response)
        msg1 = WeatherRawMessage.from_api_response(response, "{}")
        msg2 = WeatherRawMessage.from_api_response(response, "{}")
        assert msg1.event_id != msg2.event_id
