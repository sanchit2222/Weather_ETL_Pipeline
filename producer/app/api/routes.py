import logging
from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel

from app.api.auth import verify_api_key
from app.config.settings import get_settings
from app.services.producer_service import ProducerService
from app.services.openweather_client import WeatherAPIError

logger = logging.getLogger(__name__)
settings = get_settings()

router = APIRouter()


# Request body model for the single-city fetch endpoint
class FetchWeatherRequest(BaseModel):
    city: str


@router.get("/health", tags=["Health"])
async def health_check():
    # Unprotected - Docker has no way to pass headers in health checks
    return {
        "status": "healthy",
        "service": settings.app_name,
        "env": settings.app_env,
    }


@router.get("/api/v1/status", tags=["Producer"])
async def get_status(api_key: str = Depends(verify_api_key)):
    # Returns current producer configuration; requires X-API-Key
    cities = [c.strip() for c in settings.weather_cities.split(",")]

    return {
        "service": settings.app_name,
        "kafka_bootstrap_servers": settings.kafka_bootstrap_servers,
        "kafka_topic": settings.kafka_topic_raw,
        "schema_registry_url": settings.schema_registry_url,
        "configured_cities": cities,
        "fetch_interval_s": settings.fetch_interval_s,
    }


@router.post("/api/v1/fetch-weather", tags=["Producer"])
async def fetch_weather(
    body: FetchWeatherRequest,
    api_key: str = Depends(verify_api_key),
):
    # Manually triggers a fetch + publish for a single city; requires X-API-Key
    logger.info("Manual fetch triggered", extra={"city": body.city})

    service = ProducerService()

    try:
        result = await service.fetch_and_publish(body.city)
        return result

    except WeatherAPIError as e:
        logger.error(
            "Weather API error during manual fetch",
            extra={"city": body.city, "error": str(e)},
        )
        raise HTTPException(
            status_code=e.status_code,
            detail=str(e),
        )

    except Exception as e:
        logger.error(
            "Unexpected error during manual fetch",
            extra={"city": body.city, "error": str(e)},
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="An unexpected error occurred",
        )


@router.post("/api/v1/fetch-all", tags=["Producer"])
async def fetch_all(api_key: str = Depends(verify_api_key)):
    # Same operation the scheduler runs automatically, but triggered on demand; requires X-API-Key
    logger.info("Manual fetch-all triggered")

    service = ProducerService()
    results = await service.fetch_and_publish_all()

    published = sum(1 for r in results if r.get("status") == "published")
    failed = sum(1 for r in results if r.get("status") == "failed")

    return {
        "total": len(results),
        "published": published,
        "failed": failed,
        "results": results,
    }
