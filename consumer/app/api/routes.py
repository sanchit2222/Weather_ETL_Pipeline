import logging
from fastapi import APIRouter, Depends, HTTPException, status

from app.api.auth import verify_api_key
from app.config.settings import get_settings
from app.services.consumer_service import ConsumerService
from app.services.db_client import DatabaseClient

logger = logging.getLogger(__name__)
settings = get_settings()

router = APIRouter()


@router.get("/health", tags=["Health"])
async def health_check():
    # Unprotected - also checks DB so Docker knows the service is fully ready, not just the HTTP server
    db = DatabaseClient()
    db_healthy = db.health_check()

    return {
        "status": "healthy" if db_healthy else "degraded",
        "service": settings.app_name,
        "env": settings.app_env,
        "database": "connected" if db_healthy else "unreachable",
    }


@router.get("/api/v1/status", tags=["Consumer"])
async def get_status(api_key: str = Depends(verify_api_key)):
    # Returns current consumer state; requires X-API-Key
    service = ConsumerService()
    return service.get_consumer_status()


@router.get("/api/v1/weather/latest", tags=["Weather"])
async def get_latest_weather(
    limit: int = 10,
    api_key: str = Depends(verify_api_key),
):
    # Returns the most recently processed records across all cities; requires X-API-Key
    if limit < 1 or limit > 100:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="limit must be between 1 and 100",
        )

    service = ConsumerService()

    try:
        records = service.get_latest_records(limit=limit)
        return {"count": len(records), "records": records}

    except Exception as e:
        logger.error("Failed to fetch latest records", extra={"error": str(e)})
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to fetch records",
        )


@router.get("/api/v1/weather/city/{city_name}", tags=["Weather"])
async def get_weather_by_city(
    city_name: str,
    limit: int = 10,
    api_key: str = Depends(verify_api_key),
):
    # Returns recent records for a specific city (case-insensitive); requires X-API-Key
    if limit < 1 or limit > 100:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="limit must be between 1 and 100",
        )

    service = ConsumerService()

    try:
        records = service.get_records_by_city(city_name=city_name, limit=limit)

        if not records:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"No records found for city: '{city_name}'",
            )

        return {"city": city_name, "count": len(records), "records": records}

    except HTTPException:
        raise  # re-raise 404 so it doesn't get swallowed by the broad except below

    except Exception as e:
        logger.error(
            "Failed to fetch records by city",
            extra={"city": city_name, "error": str(e)},
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to fetch records",
        )
