"""Micro-batch validation, transformation, persistence, and DLQ routing."""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable

from src.config import BatchConfig
from src.data_quality import DataQualityValidator
from src.database import DatabaseWriteError, PipelineAuditEvent, PostgresWarehouse, make_audit_event
from src.drift_detector import DriftDetector
from src.monitoring import PipelineMetrics
from src.schema_validator import SchemaValidationError, SchemaValidator
from src.transformer import NormalizedSensorReading, SensorTransformer, TransformationError

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class RawKafkaMessage:
    """Lightweight representation of a consumed Kafka message."""

    raw_bytes: bytes
    topic: str
    partition: int
    offset: int
    key: bytes | None = None


@dataclass
class BatchFlushResult:
    """Outcome summary of flushing one micro-batch."""

    total_messages: int = 0
    persisted_count: int = 0
    duplicate_count: int = 0
    rejected_count: int = 0
    partition_offsets: dict[tuple[str, int], int] = field(default_factory=dict)


DlqSender = Callable[[dict[str, Any]], None]


class MicroBatchProcessor:
    """Buffers Kafka messages and flushes them by batch size or max wait time."""

    def __init__(
        self,
        schema_validator: SchemaValidator,
        drift_detector: DriftDetector,
        data_quality: DataQualityValidator,
        transformer: SensorTransformer,
        warehouse: PostgresWarehouse,
        dlq_sender: DlqSender,
        metrics: PipelineMetrics,
        batch_config: BatchConfig | None = None,
    ) -> None:
        self.schema_validator = schema_validator
        self.drift_detector = drift_detector
        self.data_quality = data_quality
        self.transformer = transformer
        self.warehouse = warehouse
        self.dlq_sender = dlq_sender
        self.metrics = metrics
        self.batch_config = batch_config or BatchConfig()

        self._buffer: list[RawKafkaMessage] = []
        self._batch_opened_at: float | None = None

    @property
    def buffer_size(self) -> int:
        return len(self._buffer)

    def add(self, message: RawKafkaMessage) -> None:
        """Add a consumed Kafka message to the current micro-batch."""
        if not self._buffer:
            self._batch_opened_at = time.monotonic()
        self._buffer.append(message)
        self.metrics.inc_consumed()
        self.metrics.set_batch_size(len(self._buffer))

    def should_flush(self, now: float | None = None) -> bool:
        """Return True if batch size limit or max wait time has been reached."""
        if not self._buffer:
            return False
        if len(self._buffer) >= self.batch_config.batch_size:
            return True
        if self._batch_opened_at is not None:
            current = now if now is not None else time.monotonic()
            if (current - self._batch_opened_at) >= self.batch_config.max_wait_seconds:
                return True
        return False

    def flush(self) -> BatchFlushResult:
        """Validate, transform, persist valid records, and route invalid records to DLQ."""
        if not self._buffer:
            return BatchFlushResult()

        started = time.monotonic()
        batch = list(self._buffer)
        self._buffer.clear()
        self._batch_opened_at = None
        self.metrics.set_batch_size(0)

        valid_readings: list[NormalizedSensorReading] = []
        valid_sources: list[RawKafkaMessage] = []
        audit_events: list[PipelineAuditEvent] = []
        rejected_count = 0
        partition_offsets: dict[tuple[str, int], int] = {}

        for msg in batch:
            partition_offsets[(msg.topic, msg.partition)] = max(
                partition_offsets.get((msg.topic, msg.partition), -1),
                msg.offset,
            )

            # 1. Schema validation (decode + JSON Schema check)
            try:
                validated = self.schema_validator.validate_bytes(msg.raw_bytes)
            except SchemaValidationError as exc:
                rejected_count += 1
                self.metrics.inc_rejected()
                if exc.error_type in {"UNKNOWN_SCHEMA_ID", "UNKNOWN_SCHEMA_VERSION", "NO_REGISTERED_SCHEMAS"}:
                    self.metrics.inc_unknown_schema_event()
                else:
                    self.metrics.inc_schema_compatibility_failure()
                self.drift_detector.record_incompatible_drift(str(exc), schema_version=exc.schema_version)

                self._route_to_dlq(
                    msg=msg,
                    error_type=exc.error_type,
                    error_message=str(exc),
                    schema_version=exc.schema_version,
                )
                audit_events.append(
                    make_audit_event(
                        event_id=self._try_extract_event_id(msg.raw_bytes),
                        event_type="SCHEMA_VALIDATION_FAILED",
                        processing_status="REJECTED",
                        schema_version=exc.schema_version,
                        error_message=str(exc),
                    )
                )
                continue

            # 2. Schema drift inspection
            drift = self.drift_detector.inspect(
                payload=validated.payload,
                schema_version=validated.schema_version,
                schema=validated.schema,
            )
            self.metrics.set_schema_version(validated.schema_version)
            if drift.version_changed:
                self.metrics.inc_schema_version_change()
                audit_events.append(
                    make_audit_event(
                        event_id=validated.payload.get("event_id"),
                        event_type="SCHEMA_DRIFT_DETECTED",
                        processing_status="COMPATIBLE",
                        schema_version=validated.schema_version,
                        error_message=drift.message,
                    )
                )

            # 3. Business-rule data quality validation
            dq_result = self.data_quality.validate(validated.payload)
            if not dq_result.is_valid:
                rejected_count += 1
                self.metrics.inc_rejected()
                for failure in dq_result.failures:
                    self.metrics.inc_dq_failure(failure.category)
                if dq_result.is_duplicate:
                    self.metrics.inc_duplicate()

                self._route_to_dlq(
                    msg=msg,
                    error_type="DATA_QUALITY_ERROR",
                    error_message=dq_result.error_summary,
                    schema_version=validated.schema_version,
                    decoded_payload=validated.payload,
                )
                audit_events.append(
                    make_audit_event(
                        event_id=validated.payload.get("event_id"),
                        event_type="DATA_QUALITY_FAILED",
                        processing_status="REJECTED",
                        schema_version=validated.schema_version,
                        error_message=dq_result.error_summary,
                    )
                )
                continue

            # 4. Transformation and enrichment
            try:
                reading = self.transformer.transform(
                    payload=validated.payload,
                    schema_version=validated.schema_version,
                    source_topic=msg.topic,
                )
            except TransformationError as exc:
                rejected_count += 1
                self.metrics.inc_rejected()
                self.metrics.inc_error()
                self._route_to_dlq(
                    msg=msg,
                    error_type="TRANSFORMATION_ERROR",
                    error_message=str(exc),
                    schema_version=validated.schema_version,
                    decoded_payload=validated.payload,
                )
                audit_events.append(
                    make_audit_event(
                        event_id=validated.payload.get("event_id"),
                        event_type="TRANSFORMATION_FAILED",
                        processing_status="REJECTED",
                        schema_version=validated.schema_version,
                        error_message=str(exc),
                    )
                )
                continue

            valid_readings.append(reading)
            valid_sources.append(msg)

        # 5. Persist valid micro-batch to PostgreSQL
        persisted_count = 0
        duplicate_count = 0
        if valid_readings or audit_events:
            try:
                persisted_count, duplicate_count = self.warehouse.write_batch(
                    readings=valid_readings,
                    audit_events=audit_events,
                )
                if persisted_count > 0:
                    self.metrics.inc_processed(persisted_count)
                if duplicate_count > 0:
                    self.metrics.inc_duplicate(duplicate_count)
            except DatabaseWriteError as exc:
                self.metrics.inc_error()
                logger.error("Batch DB write failed after retries; routing %d records to DLQ: %s", len(valid_readings), exc)
                for reading, src_msg in zip(valid_readings, valid_sources):
                    rejected_count += 1
                    self.metrics.inc_rejected()
                    self._route_to_dlq(
                        msg=src_msg,
                        error_type="DATABASE_WRITE_ERROR",
                        error_message=str(exc),
                        schema_version=reading.schema_version,
                    )

        elapsed = time.monotonic() - started
        self.metrics.observe_duration(elapsed)

        return BatchFlushResult(
            total_messages=len(batch),
            persisted_count=persisted_count,
            duplicate_count=duplicate_count,
            rejected_count=rejected_count,
            partition_offsets=partition_offsets,
        )

    def _route_to_dlq(
        self,
        msg: RawKafkaMessage,
        error_type: str,
        error_message: str,
        schema_version: int | None = None,
        decoded_payload: dict[str, Any] | None = None,
    ) -> None:
        """Build a structured DLQ envelope preserving the original payload and metadata."""
        if decoded_payload is not None:
            original_payload: Any = decoded_payload
        else:
            try:
                original_payload = msg.raw_bytes.decode("utf-8", errors="replace")
            except Exception:
                original_payload = repr(msg.raw_bytes)

        dlq_record = {
            "error_type": error_type,
            "error_message": error_message,
            "original_topic": msg.topic,
            "original_partition": msg.partition,
            "original_offset": msg.offset,
            "detection_timestamp": datetime.now(timezone.utc).isoformat(),
            "schema_version": schema_version,
            "original_payload": original_payload,
        }
        self.dlq_sender(dlq_record)
        logger.warning(
            "Routed message to DLQ",
            extra={
                "error_type": error_type,
                "original_topic": msg.topic,
                "partition": msg.partition,
                "offset": msg.offset,
                "schema_version": schema_version,
            },
        )

    @staticmethod
    def _try_extract_event_id(raw_bytes: bytes) -> str | None:
        try:
            text = raw_bytes[5:].decode("utf-8") if len(raw_bytes) >= 5 and raw_bytes[0] == 0 else raw_bytes.decode("utf-8")
            obj = json.loads(text)
            if isinstance(obj, dict) and obj.get("event_id"):
                return str(obj["event_id"])
        except Exception:
            pass
        return None
