import asyncio
import logging
import logging.config
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.routes import router
from app.config.settings import get_settings
from app.services.kafka_consumer import KafkaConsumerClient
from app.services.db_client import DatabaseClient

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


def run_consumer_loop(consumer: KafkaConsumerClient) -> None:
    # Called via asyncio.to_thread() so the blocking consume loop runs off the async event loop
    consumer.start_consuming()


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup: connect DB + Kafka, launch consumer thread. Shutdown: stop consumer, disconnect both.
    logger.info("Starting weather consumer service", extra={"env": settings.app_env})

    db = DatabaseClient()
    kafka_consumer = KafkaConsumerClient()

    db.connect()
    kafka_consumer.connect()

    consumer_task = asyncio.create_task(
        asyncio.to_thread(run_consumer_loop, kafka_consumer)
    )

    logger.info("Weather consumer service started successfully")

    yield

    logger.info("Shutting down weather consumer service...")

    kafka_consumer.stop()

    try:
        await consumer_task
    except Exception as e:
        logger.error("Error waiting for consumer task to finish", extra={"error": str(e)})

    kafka_consumer.disconnect()
    db.disconnect()

    logger.info("Weather consumer service shut down cleanly")


app = FastAPI(
    title="Weather Consumer Service",
    description="Consumes weather data from Kafka, transforms it, and stores it in PostgreSQL.",
    version="1.0.0",
    lifespan=lifespan,
)

app.include_router(router)
