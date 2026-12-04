"""Kafka streaming consumer with manual offset commits and graceful shutdown."""

from __future__ import annotations

import json
import logging
import signal
from typing import Any

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

from consumer.batch_processor import BatchFlushResult, MicroBatchProcessor, RawKafkaMessage
from src.config import PipelineConfig
from src.data_quality import DataQualityValidator
from src.database import PostgresWarehouse
from src.drift_detector import DriftDetector
from src.monitoring import PipelineMetrics
from src.schema_manager import SchemaManager, SchemaRegistryError
from src.schema_validator import SchemaValidator
from src.transformer import SensorTransformer

logger = logging.getLogger(__name__)


class IoTStreamingConsumer:
    """Continuously consumes IoT sensor events, processes micro-batches, and commits offsets."""

    def __init__(
        self,
        config: PipelineConfig | None = None,
        kafka_consumer: Any = None,
        dlq_producer: Any = None,
        warehouse: PostgresWarehouse | None = None,
        schema_manager: SchemaManager | None = None,
        metrics: PipelineMetrics | None = None,
    ) -> None:
        self.config = config or PipelineConfig()
        self.metrics = metrics or PipelineMetrics()
        self.schema_manager = schema_manager or SchemaManager(self.config.schema_registry)
        self.warehouse = warehouse or PostgresWarehouse(self.config.postgres)

        self._consumer = kafka_consumer or Consumer(
            {
                "bootstrap.servers": self.config.kafka.bootstrap_servers,
                "group.id": self.config.kafka.consumer_group_id,
                "auto.offset.reset": self.config.kafka.auto_offset_reset,
                "enable.auto.commit": False,
            }
        )
        self._dlq_producer = dlq_producer or Producer(
            {
                "bootstrap.servers": self.config.kafka.bootstrap_servers,
                "acks": "all",
                "retries": 3,
            }
        )

        self.schema_validator = SchemaValidator(self.schema_manager)
        self.drift_detector = DriftDetector()
        self.data_quality = DataQualityValidator(self.config.data_quality)
        self.transformer = SensorTransformer(source_topic=self.config.kafka.events_topic)

        self.batch_processor = MicroBatchProcessor(
            schema_validator=self.schema_validator,
            drift_detector=self.drift_detector,
            data_quality=self.data_quality,
            transformer=self.transformer,
            warehouse=self.warehouse,
            dlq_sender=self._send_to_dlq,
            metrics=self.metrics,
            batch_config=self.config.batch,
        )
        self._running = True

    def stop(self) -> None:
        """Request graceful consumer shutdown."""
        self._running = False

    def _send_to_dlq(self, dlq_record: dict[str, Any]) -> None:
        """Publish a rejected event envelope to the Dead Letter Topic."""
        payload = json.dumps(dlq_record, default=str).encode("utf-8")
        self._dlq_producer.produce(
            topic=self.config.kafka.dlq_topic,
            value=payload,
        )
        self._dlq_producer.poll(0)

    def _commit_batch_offsets(self, result: BatchFlushResult) -> None:
        """Commit Kafka offsets only after batch persistence and DLQ routing succeed."""
        if not result.partition_offsets:
            return
        self._dlq_producer.flush(timeout=10.0)
        offsets = [
            TopicPartition(topic, partition, offset + 1)
            for (topic, partition), offset in result.partition_offsets.items()
        ]
        self._consumer.commit(offsets=offsets, asynchronous=False)
        logger.debug(
            "Committed Kafka offsets",
            extra={
                "offsets": [(tp.topic, tp.partition, tp.offset) for tp in offsets],
                "persisted": result.persisted_count,
                "rejected": result.rejected_count,
                "duplicates": result.duplicate_count,
            },
        )

    def process_once(self) -> BatchFlushResult | None:
        """Poll a single message (for testing or stepped execution) and flush if ready."""
        msg = self._consumer.poll(timeout=self.config.kafka.poll_timeout_seconds)
        if msg is not None:
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    logger.error("Kafka consumer error: %s", msg.error())
                    self.metrics.inc_error()
            else:
                raw = RawKafkaMessage(
                    raw_bytes=msg.value() or b"",
                    topic=msg.topic(),
                    partition=msg.partition(),
                    offset=msg.offset(),
                    key=msg.key(),
                )
                self.batch_processor.add(raw)

        if self.batch_processor.should_flush():
            result = self.batch_processor.flush()
            self._commit_batch_offsets(result)
            return result
        return None

    def run(self, max_messages: int | None = None) -> None:
        """Start the streaming consumer loop until stopped or max_messages reached."""
        if self.config.monitoring.enable_metrics_server:
            try:
                self.metrics.start_server(self.config.monitoring.metrics_port)
                logger.info(
                    "Started Prometheus metrics server",
                    extra={"port": self.config.monitoring.metrics_port},
                )
            except OSError as exc:
                logger.warning("Could not start metrics server: %s", exc)

        self.warehouse.initialize_schema()

        try:
            versions = self.schema_manager.refresh_versions()
            logger.info("Loaded registered schemas", extra={"versions": versions})
        except SchemaRegistryError as exc:
            logger.warning("Schema Registry refresh failed at startup: %s; loading local schemas", exc)
            self.schema_manager.load_local_schemas()

        self._consumer.subscribe([self.config.kafka.events_topic])
        logger.info(
            "Subscribed to Kafka topic",
            extra={"topic": self.config.kafka.events_topic, "group_id": self.config.kafka.consumer_group_id},
        )

        def _handle_signal(signum: int, _frame: Any) -> None:
            logger.info("Consumer received signal %s; initiating graceful shutdown", signum)
            self.stop()

        try:
            signal.signal(signal.SIGINT, _handle_signal)
            signal.signal(signal.SIGTERM, _handle_signal)
        except ValueError:
            pass

        try:
            while self._running:
                if max_messages is not None and self.metrics.counts["consumed"] >= max_messages:
                    break
                self.process_once()
        finally:
            if self.batch_processor.buffer_size > 0:
                logger.info("Flushing remaining %d buffered messages before shutdown", self.batch_processor.buffer_size)
                result = self.batch_processor.flush()
                self._commit_batch_offsets(result)
            self._dlq_producer.flush(timeout=10.0)
            self._consumer.close()
            self.warehouse.close()
            logger.info("Streaming consumer shut down cleanly", extra={"metrics": self.metrics.snapshot()})
