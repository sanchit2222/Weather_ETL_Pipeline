import httpx
import logging
from tenacity import retry, stop_after_attempt, wait_fixed, retry_if_exception_type

from app.config.settings import get_settings

logger = logging.getLogger(__name__)
settings = get_settings()


class WeatherClient:
    # The only place in the producer that talks to the OpenWeather API

    def __init__(self):
        self._base_url = settings.weather_api_base_url
        self._api_key = settings.weather_api_key
        self._timeout = settings.weather_api_timeout_s

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_fixed(0.5),
        retry=retry_if_exception_type((httpx.TimeoutException, httpx.NetworkError)),
        reraise=True,
    )
    async def fetch(self, city: str) -> dict:
        # Retries up to 3 times on network errors, never retries on API-level errors (bad key, unknown city)
        params = {
            "q": city,
            "appid": self._api_key,
            "units": "standard",  # Kelvin - we convert in the consumer
        }

        logger.info("Fetching weather data", extra={"city": city})

        async with httpx.AsyncClient(timeout=self._timeout) as client:
            response = await client.get(self._base_url, params=params)

        if response.status_code == 401:
            raise WeatherAPIError(
                f"Invalid API key. Check WEATHER_API_KEY in your .env file.",
                status_code=401,
            )

        if response.status_code == 404:
            raise WeatherAPIError(
                f"City not found: '{city}'. Check spelling or try a different city name.",
                status_code=404,
            )

        if response.status_code != 200:
            raise WeatherAPIError(
                f"Unexpected response from OpenWeather API: HTTP {response.status_code}",
                status_code=response.status_code,
            )

        payload = response.json()

        logger.info(
            "Weather data fetched successfully",
            extra={"city": city, "cod": payload.get("cod")},
        )

        return payload


class WeatherAPIError(Exception):
    # Raised when the OpenWeather API returns an error - carries the HTTP status code

    def __init__(self, message: str, status_code: int):
        super().__init__(message)
        self.status_code = status_code
