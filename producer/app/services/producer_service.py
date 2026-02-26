import json
import logging
from pydantic import ValidationError

from app.config.settings import get_settings
from app.services.openweather_client import WeatherClient, WeatherAPIError
from app.services.kafka_producer import KafkaProducerClient
from app.schemas.openweather import WeatherAPIResponse, WeatherRawMessage

logger = logging.getLogger(__name__)
settings = get_settings()


class ProducerService:
    # Orchestrates the full fetch → validate → publish flow; endpoints call this, not the clients directly

    def __init__(self):
        self._weather_client = WeatherClient()
        self._kafka_producer = KafkaProducerClient()

    async def fetch_and_publish(self, city: str) -> dict:
        # Fetches weather for one city, validates the response, and publishes to Kafka
        logger.info("Starting fetch and publish", extra={"city": city})

        # Step 1 - Fetch raw dict from OpenWeather API
        raw_dict = await self._weather_client.fetch(city)

        # Capture the original JSON string before Pydantic touches it (for audit/replay)
        raw_payload_str = json.dumps(raw_dict)

        # Step 2 - Validate the nested API response with Pydantic
        try:
            api_response = WeatherAPIResponse(**raw_dict)
        except ValidationError as e:
            logger.error(
                "API response failed Pydantic validation",
                extra={"city": city, "errors": e.errors()},
            )
            raise

        # Step 3 - Flatten and enrich into Avro-ready message
        message = WeatherRawMessage.from_api_response(
            response=api_response,
            raw_payload=raw_payload_str,
        )

        # Step 4 - Publish to Kafka
        self._kafka_producer.publish(message)

        logger.info(
            "Fetch and publish complete",
            extra={"city": city, "event_id": message.event_id},
        )

        return {
            "event_id": message.event_id,
            "city": message.city_name,
            "country": message.sys_country,
            "status": "published",
            "fetched_at": message.fetched_at,
            "kafka_topic": settings.kafka_topic_raw,
        }

    async def fetch_and_publish_all(self) -> list[dict]:
        # Fetches all cities from settings.weather_cities; one failure doesn't stop the others
        cities = [c.strip() for c in settings.weather_cities.split(",")]
        results = []

        logger.info("Starting scheduled fetch for all cities", extra={"cities": cities})

        for city in cities:
            try:
                result = await self.fetch_and_publish(city)
                results.append(result)

            except WeatherAPIError as e:
                logger.error(
                    "Weather API error for city",
                    extra={"city": city, "error": str(e), "status_code": e.status_code},
                )
                results.append({
                    "city": city,
                    "status": "failed",
                    "error": str(e),
                })

            except ValidationError as e:
                logger.error(
                    "Validation error for city",
                    extra={"city": city, "error": str(e)},
                )
                results.append({
                    "city": city,
                    "status": "failed",
                    "error": "API response validation failed",
                })

            except Exception as e:
                logger.error(
                    "Unexpected error for city",
                    extra={"city": city, "error": str(e)},
                )
                results.append({
                    "city": city,
                    "status": "failed",
                    "error": "Unexpected error occurred",
                })

        published = sum(1 for r in results if r["status"] == "published")
        failed = sum(1 for r in results if r["status"] == "failed")

        logger.info(
            "Scheduled fetch complete",
            extra={"total": len(cities), "published": published, "failed": failed},
        )

        return results
