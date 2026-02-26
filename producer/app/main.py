import asyncio
import logging
import logging.config
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.routes import router
from app.config.settings import get_settings
from app.services.kafka_producer import KafkaProducerClient
from app.services.producer_service import ProducerService

settings = get_settings()


# JSON logging - configured once here so every module's getLogger() uses this format
LOGGING_CONFIG = {
    "version": 1,
    "disable_existing_loggers": False,
    "formatters": {
        "json": {
            "()": "pythonjsonlogger.jsonlogger.JsonFormatter",
            "format": "%(asctime)s %(name)s %(levelname)s %(message)s",
        },
    },
    "handlers": {
        "console": {
            "class": "logging.StreamHandler",
            "formatter": "json",
        },
    },
    "root": {
        "level": settings.log_level,
        "handlers": ["console"],
    },
}

logging.config.dictConfig(LOGGING_CONFIG)
logger = logging.getLogger(__name__)


async def run_scheduler(service: ProducerService) -> None:
    # Background loop that calls fetch_and_publish_all() every fetch_interval_s; fetch_interval_s=0 disables it
    if settings.fetch_interval_s == 0:
        logger.info("Scheduler disabled (fetch_interval_s=0). Use the API to trigger fetches manually.")
        return

    logger.info(
        "Scheduler started",
        extra={"fetch_interval_s": settings.fetch_interval_s},
    )

    while True:
        await asyncio.sleep(settings.fetch_interval_s)

        logger.info("Scheduler triggering scheduled fetch")

        try:
            results = await service.fetch_and_publish_all()
            published = sum(1 for r in results if r.get("status") == "published")
            failed = sum(1 for r in results if r.get("status") == "failed")
            logger.info(
                "Scheduled fetch complete",
                extra={"published": published, "failed": failed},
            )
        except Exception as e:
            # Catch-all so a single failed cycle never kills the scheduler loop
            logger.error(
                "Scheduler cycle failed unexpectedly",
                extra={"error": str(e)},
            )


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup: connect Kafka, launch scheduler. Shutdown: cancel scheduler, flush and disconnect Kafka.
    logger.info("Starting weather producer service", extra={"env": settings.app_env})

    kafka_producer = KafkaProducerClient()
    kafka_producer.connect()

    service = ProducerService()
    scheduler_task = asyncio.create_task(run_scheduler(service))

    logger.info("Weather producer service started successfully")

    yield

    logger.info("Shutting down weather producer service...")

    scheduler_task.cancel()
    try:
        await scheduler_task
    except asyncio.CancelledError:
        logger.info("Scheduler task cancelled cleanly")

    kafka_producer.disconnect()

    logger.info("Weather producer service shut down cleanly")


app = FastAPI(
    title="Weather Producer Service",
    description="Fetches weather data from OpenWeather API and publishes to Kafka.",
    version="1.0.0",
    lifespan=lifespan,
)

app.include_router(router)
