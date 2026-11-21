import logging
import os
import time
from pathlib import Path

from confluent_kafka import KafkaException, Producer
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from .models import MovieEvent

log = logging.getLogger(__name__)


class MovieEventProducer:
    def __init__(self) -> None:
        self.topic = os.getenv("KAFKA_TOPIC", "movie-events")
        schema_text = Path(os.getenv("AVRO_SCHEMA_PATH", "/app/schema/movie_event.avsc")).read_text()

        registry = SchemaRegistryClient({"url": os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")})
        self.schema_id = self._register_schema(registry, schema_text)
        self.serializer = AvroSerializer(
            registry,
            schema_text,
            conf={"auto.register.schemas": True, "subject.name.strategy": self._subject_name},
        )
        self.producer = Producer(
            {
                "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka-1:9092,kafka-2:9092"),
                "acks": "all",
                "enable.idempotence": True,
                "retries": 5,
                "retry.backoff.ms": 200,
                "delivery.timeout.ms": 15000,
                "client.id": "movie-service-producer",
            }
        )
        log.info("schema registered subject=%s-value schema_id=%s", self.topic, self.schema_id)

    def _subject_name(self, _context, _schema_name: str) -> str:
        return f"{self.topic}-value"

    def _register_schema(self, registry: SchemaRegistryClient, schema_text: str) -> int:
        last_error = None
        for attempt in range(1, 6):
            try:
                return registry.register_schema(f"{self.topic}-value", Schema(schema_text, "AVRO"))
            except Exception as error:
                last_error = error
                delay = 0.5 * (2 ** (attempt - 1))
                log.warning("schema registration failed attempt=%s delay=%.1f", attempt, delay)
                time.sleep(delay)
        raise RuntimeError("cannot register Avro schema") from last_error

    def publish(self, event: MovieEvent) -> None:
        payload = self.serializer(
            event.to_avro(),
            SerializationContext(self.topic, MessageField.VALUE),
        )
        last_error = None
        for attempt in range(1, 6):
            try:
                delivery_errors = []

                def delivery_report(error, message) -> None:
                    if error is not None:
                        delivery_errors.append(error)
                    else:
                        log.debug("Kafka delivery partition=%s offset=%s", message.partition(), message.offset())

                self.producer.produce(
                    topic=self.topic,
                    key=event.user_id.encode(),
                    value=payload,
                    on_delivery=delivery_report,
                )
                remaining = self.producer.flush(10)
                if remaining:
                    raise TimeoutError(f"{remaining} Kafka message(s) not delivered")
                if delivery_errors:
                    raise KafkaException(delivery_errors[0])
                log.info(
                    "published event_id=%s event_type=%s timestamp=%s key=%s",
                    event.event_id,
                    event.event_type.value,
                    event.timestamp.isoformat(),
                    event.user_id,
                )
                return
            except (BufferError, KafkaException, TimeoutError) as error:
                last_error = error
                delay = 0.2 * (2 ** (attempt - 1))
                log.warning("publish failed event_id=%s attempt=%s delay=%.1f", event.event_id, attempt, delay)
                time.sleep(delay)
        raise RuntimeError("Kafka publication failed") from last_error
