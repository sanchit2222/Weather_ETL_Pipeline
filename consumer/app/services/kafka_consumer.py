import json
import logging
import threading
from confluent_kafka import Consumer, KafkaError
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField

from app.config.settings import get_settings
from app.services.transformer import Transformer
from app.services.db_client import DatabaseClient

logger = logging.getLogger(__name__)
settings = get_settings()


class KafkaConsumerClient:
    # Singleton Kafka consumer - one persistent connection for the process lifetime

    _instance = None
    _lock = threading.Lock()

    def __new__(cls):
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._consumer = None
                    cls._instance._deserializer = None
                    cls._instance._connected = False
                    cls._instance._running = False
        return cls._instance

    def connect(self) -> None:
        # Loads the Avro schema, connects to Schema Registry, creates Consumer, and subscribes to raw_weather
        if self._connected:
            logger.warning("KafkaConsumerClient.connect() called but already connected. Skipping.")
            return

        logger.info(
            "Connecting to Kafka broker",
            extra={"bootstrap_servers": settings.kafka_bootstrap_servers},
        )

        schema_str = self._load_schema("shared/schemas/weather_raw.avsc")

        schema_registry_client = SchemaRegistryClient({"url": settings.schema_registry_url})

        self._deserializer = AvroDeserializer(
            schema_registry_client=schema_registry_client,
            schema_str=schema_str,
        )

        self._consumer = Consumer({
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": settings.kafka_consumer_group_id,
            "auto.offset.reset": settings.kafka_auto_offset_reset,
            # Disabled - we commit manually after a successful DB write to avoid data loss
            "enable.auto.commit": False,
        })

        self._consumer.subscribe([settings.kafka_topic_raw])

        self._connected = True
        logger.info(
            "Kafka consumer connected and subscribed",
            extra={
                "topic": settings.kafka_topic_raw,
                "group_id": settings.kafka_consumer_group_id,
            },
        )

    def start_consuming(self) -> None:
        # Blocking loop: deserialize → transform → write to DB → commit offset; bad messages are logged and skipped
        if not self._connected or self._consumer is None:
            raise RuntimeError("KafkaConsumerClient is not connected. Call connect() first.")

        self._running = True
        transformer = Transformer()
        db = DatabaseClient()

        logger.info("Consumer loop started")

        while self._running:
            msg = self._consumer.poll(timeout=settings.kafka_consumer_poll_timeout_s)

            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    logger.debug(
                        "Reached end of partition",
                        extra={"partition": msg.partition(), "offset": msg.offset()},
                    )
                else:
                    logger.error(
                        "Kafka consumer error",
                        extra={"error": str(msg.error())},
                    )
                continue

            try:
                # Step 1 - Deserialize Avro binary → Python dict
                raw_dict = self._deserializer(
                    msg.value(),
                    SerializationContext(msg.topic(), MessageField.VALUE),
                )

                logger.info(
                    "Message received from Kafka",
                    extra={
                        "topic": msg.topic(),
                        "partition": msg.partition(),
                        "offset": msg.offset(),
                        "event_id": raw_dict.get("event_id"),
                        "city": raw_dict.get("city_name"),
                    },
                )

                # Step 2 - Transform dict → WeatherRecord
                record = transformer.transform(raw_dict)

                # Step 3 - Write to PostgreSQL
                with db.get_session() as session:
                    session.add(record)
                    session.commit()

                logger.info(
                    "Record written to database",
                    extra={
                        "event_id": raw_dict.get("event_id"),
                        "city": raw_dict.get("city_name"),
                    },
                )

                # Step 4 - Commit offset AFTER successful DB write
                # If we crash before this, Kafka replays the message; UniqueConstraint on event_id makes that safe
                self._consumer.commit(message=msg, asynchronous=False)

            except Exception as e:
                logger.error(
                    "Failed to process message",
                    extra={
                        "error": str(e),
                        "topic": msg.topic(),
                        "partition": msg.partition(),
                        "offset": msg.offset(),
                    },
                )
                # Do NOT commit offset - Kafka will redeliver this message on restart

        logger.info("Consumer loop stopped")

    def stop(self) -> None:
        # Signals the consume loop to exit cleanly after the current message
        logger.info("Stop signal received - consumer loop will exit after current message")
        self._running = False

    def disconnect(self) -> None:
        # Closes the Kafka consumer connection cleanly
        if self._consumer:
            self._consumer.close()
            self._connected = False
            logger.info("Kafka consumer disconnected")

    @staticmethod
    def _load_schema(path: str) -> str:
        # Reads the Avro schema file from disk as a JSON string
        with open(path, "r") as f:
            return json.dumps(json.load(f))
