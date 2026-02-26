import json
import logging
import threading
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField

from app.config.settings import get_settings
from app.schemas.openweather import WeatherRawMessage

logger = logging.getLogger(__name__)
settings = get_settings()


class KafkaProducerClient:
    # Singleton Kafka producer - one persistent connection for the process lifetime

    _instance = None
    _lock = threading.Lock()

    def __new__(cls):
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._connected = False
                    cls._instance._producer = None
                    cls._instance._serializer = None
        return cls._instance

    def connect(self) -> None:
        # Loads the Avro schema, connects to Schema Registry and Kafka broker
        if self._connected:
            logger.warning("KafkaProducerClient.connect() called but already connected. Skipping.")
            return

        logger.info("Connecting to Kafka broker", extra={"bootstrap_servers": settings.kafka_bootstrap_servers})

        schema_str = self._load_schema("shared/schemas/weather_raw.avsc")

        schema_registry_client = SchemaRegistryClient({"url": settings.schema_registry_url})

        self._serializer = AvroSerializer(
            schema_registry_client=schema_registry_client,
            schema_str=schema_str,
        )

        self._producer = Producer({
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "acks": settings.kafka_producer_acks,
            "retries": settings.kafka_producer_retries,
            "retry.backoff.ms": settings.kafka_producer_retry_backoff_ms,
            # Guarantees exactly-once delivery even on retries
            "enable.idempotence": True,
        })

        self._connected = True
        logger.info("Kafka producer connected successfully")

    def publish(self, message: WeatherRawMessage) -> None:
        # Serializes with Avro and publishes to raw_weather; key=city_name keeps city messages on the same partition
        if not self._connected or self._producer is None:
            raise RuntimeError("KafkaProducerClient is not connected. Call connect() first.")

        message_dict = message.model_dump()

        serialized_value = self._serializer(
            message_dict,
            SerializationContext(settings.kafka_topic_raw, MessageField.VALUE),
        )

        self._producer.produce(
            topic=settings.kafka_topic_raw,
            key=message.city_name,
            value=serialized_value,
            on_delivery=self._delivery_callback,
        )

        # poll(0) triggers delivery callbacks without blocking
        self._producer.poll(0)

        logger.info(
            "Message published to Kafka",
            extra={
                "topic": settings.kafka_topic_raw,
                "city": message.city_name,
                "event_id": message.event_id,
            },
        )

    def flush(self) -> None:
        # Blocks until all buffered messages are delivered - call before shutdown
        if self._producer:
            logger.info("Flushing Kafka producer buffer...")
            self._producer.flush()
            logger.info("Kafka producer buffer flushed")

    def disconnect(self) -> None:
        # Flushes remaining messages then closes the connection cleanly
        self.flush()
        self._connected = False
        self._producer = None
        logger.info("Kafka producer disconnected")

    @staticmethod
    def _delivery_callback(err, msg) -> None:
        # Called by Kafka after each message is delivered (or fails)
        if err:
            logger.error(
                "Message delivery failed",
                extra={"error": str(err), "topic": msg.topic()},
            )
        else:
            logger.debug(
                "Message delivered successfully",
                extra={
                    "topic": msg.topic(),
                    "partition": msg.partition(),
                    "offset": msg.offset(),
                },
            )

    @staticmethod
    def _load_schema(path: str) -> str:
        # Reads the Avro schema file from disk as a JSON string
        with open(path, "r") as f:
            return json.dumps(json.load(f))
