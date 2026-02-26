import secrets
import logging
from fastapi import Security, HTTPException, status
from fastapi.security import APIKeyHeader

from app.config.settings import get_settings

logger = logging.getLogger(__name__)
settings = get_settings()

# Tells FastAPI to look for X-API-Key on incoming requests; auto_error=False so we handle missing keys ourselves
api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


async def verify_api_key(api_key: str = Security(api_key_header)) -> str:
    # Returns the key if valid; raises 401 if missing, 403 if wrong
    if api_key is None:
        logger.warning("Request rejected - missing X-API-Key header")
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="X-API-Key header is missing",
        )

    # compare_digest takes the same time regardless of where mismatch occurs - prevents timing attacks
    if not secrets.compare_digest(api_key, settings.consumer_api_key):
        logger.warning("Request rejected - invalid API key")
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Invalid API key",
        )

    logger.debug("API key verified successfully")
    return api_key
