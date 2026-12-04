"""Integration-style unit tests for micro-batching, DB retries, DLQ routing, and offset commits."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import psycopg2
import pytest

from consumer.batch_processor import MicroBatchProcessor, RawKafkaMessage
from consumer.kafka_consumer import IoTStreamingConsumer
from src.config import BatchConfig, PipelineConfig, PostgresConfig, SchemaRegistryConfig
from src.data_quality import DataQualityValidator
from src.database import DatabaseWriteError, PostgresWarehouse
from src.drift_detector import DriftDetector
from src.monitoring import PipelineMetrics
from src.schema_manager import SchemaManager
from src.schema_validator import SchemaValidator
from src.transformer import SensorTransformer

SCHEMAS_DIR = Path(__file__).resolve().parent.parent / "schemas"


def _build_processor(
    batch_size: int = 100,
    max_wait_seconds: float = 5.0,
    warehouse: Any = None,
) -> tuple[MicroBatchProcessor, list[dict[str, Any]], PipelineMetrics]:
    mgr = SchemaManager(SchemaRegistryConfig(schemas_dir=SCHEMAS_DIR))
    mgr.load_local_schemas(SCHEMAS_DIR)
    dlq_records: list[dict[str, Any]] = []
    metrics = PipelineMetrics()

    if warehouse is None:
        warehouse = MagicMock(spec=PostgresWarehouse)
        warehouse.write_batch.side_effect = lambda readings, audit_events=None: (len(readings), 0)

    processor = MicroBatchProcessor(
        schema_validator=SchemaValidator(mgr),
        drift_detector=DriftDetector(),
        data_quality=DataQualityValidator(),
        transformer=SensorTransformer(),
        warehouse=warehouse,
        dlq_sender=dlq_records.append,
        metrics=metrics,
        batch_config=BatchConfig(batch_size=batch_size, max_wait_seconds=max_wait_seconds),
    )
    return processor, dlq_records, metrics


def test_micro_batch_flushes_on_size_and_separates_valid_and_invalid() -> None:
    processor, dlq_records, metrics = _build_processor(batch_size=3, max_wait_seconds=60.0)

    v1_bytes = json.dumps(
        {
            "event_id": "evt_b1",
            "device_id": "sensor_101",
            "timestamp": "2026-12-04T10:00:00Z",
            "temperature": 25.0,
            "humidity": 55.0,
        }
    ).encode("utf-8")
    v3_bytes = json.dumps(
        {
            "event_id": "evt_b2",
            "device_id": "sensor_102",
            "timestamp": "2026-12-04T10:01:00Z",
            "temperature": 26.0,
            "humidity": 58.0,
            "firmware_version": "v3.2.0",
        }
    ).encode("utf-8")
    bad_bytes = json.dumps(
        {
            "event_id": "evt_bad",
            "device_id": "sensor_101",
            "timestamp": "2026-12-04T10:02:00Z",
            "temperature": "invalid",
            "humidity": 50.0,
        }
    ).encode("utf-8")

    processor.add(RawKafkaMessage(v1_bytes, "iot-sensor-events", 0, 10))
    assert processor.should_flush() is False
    processor.add(RawKafkaMessage(v3_bytes, "iot-sensor-events", 0, 11))
    assert processor.should_flush() is False
    processor.add(RawKafkaMessage(bad_bytes, "iot-sensor-events", 0, 12))
    assert processor.should_flush() is True

    result = processor.flush()
    assert result.total_messages == 3
    assert result.persisted_count == 2
    assert result.rejected_count == 1
    assert result.partition_offsets == {("iot-sensor-events", 0): 12}
    assert len(dlq_records) == 1
    assert dlq_records[0]["error_type"] == "SCHEMA_VALIDATION_ERROR"
    assert dlq_records[0]["original_offset"] == 12
    assert metrics.counts["processed"] == 2
    assert metrics.counts["rejected"] == 1
    assert metrics.counts["schema_version_changes"] == 1


def test_micro_batch_flushes_on_timeout() -> None:
    processor, _, _ = _build_processor(batch_size=100, max_wait_seconds=0.05)
    msg_bytes = json.dumps(
        {
            "event_id": "evt_t1",
            "device_id": "sensor_101",
            "timestamp": "2026-12-04T10:00:00Z",
            "temperature": 22.0,
            "humidity": 50.0,
        }
    ).encode("utf-8")
    processor.add(RawKafkaMessage(msg_bytes, "iot-sensor-events", 1, 5))
    assert processor.should_flush() is False
    time.sleep(0.07)
    assert processor.should_flush() is True


def test_db_retry_bounded_and_routes_to_dlq_on_exhaustion() -> None:
    failing_warehouse = MagicMock(spec=PostgresWarehouse)
    failing_warehouse.write_batch.side_effect = DatabaseWriteError("DB unavailable")
    processor, dlq_records, metrics = _build_processor(batch_size=1, warehouse=failing_warehouse)

    msg_bytes = json.dumps(
        {
            "event_id": "evt_db_fail",
            "device_id": "sensor_101",
            "timestamp": "2026-12-04T10:00:00Z",
            "temperature": 22.0,
            "humidity": 50.0,
        }
    ).encode("utf-8")
    processor.add(RawKafkaMessage(msg_bytes, "iot-sensor-events", 0, 99))
    result = processor.flush()

    assert result.persisted_count == 0
    assert result.rejected_count == 1
    assert len(dlq_records) == 1
    assert dlq_records[0]["error_type"] == "DATABASE_WRITE_ERROR"
    assert metrics.counts["errors"] >= 1


def test_postgres_warehouse_retries_transient_operational_error(monkeypatch: pytest.MonkeyPatch) -> None:
    wh = PostgresWarehouse(PostgresConfig(max_retries=3, retry_backoff_seconds=0.0))
    attempts = {"count": 0}

    mock_conn = MagicMock()
    mock_conn.closed = 0

    def fake_connect(_dsn: str) -> Any:
        attempts["count"] += 1
        if attempts["count"] < 2:
            raise psycopg2.OperationalError("transient connection drop")
        return mock_conn

    monkeypatch.setattr(psycopg2, "connect", fake_connect)
    conn = wh._execute_with_retry("test_op", lambda c: c)
    assert conn is mock_conn
    assert attempts["count"] == 2


def test_consumer_commits_offsets_only_after_flush() -> None:
    cfg = PipelineConfig(
        batch=BatchConfig(batch_size=1, max_wait_seconds=5.0),
        schema_registry=SchemaRegistryConfig(schemas_dir=SCHEMAS_DIR),
    )
    mgr = SchemaManager(cfg.schema_registry)
    mgr.load_local_schemas(SCHEMAS_DIR)

    mock_consumer = MagicMock()
    mock_msg = MagicMock()
    mock_msg.error.return_value = None
    mock_msg.topic.return_value = "iot-sensor-events"
    mock_msg.partition.return_value = 0
    mock_msg.offset.return_value = 41
    mock_msg.key.return_value = b"sensor_101"
    mock_msg.value.return_value = json.dumps(
        {
            "event_id": "evt_commit_1",
            "device_id": "sensor_101",
            "timestamp": "2026-12-04T10:00:00Z",
            "temperature": 23.0,
            "humidity": 48.0,
        }
    ).encode("utf-8")
    mock_consumer.poll.return_value = mock_msg

    mock_dlq_producer = MagicMock()
    mock_warehouse = MagicMock(spec=PostgresWarehouse)
    mock_warehouse.write_batch.return_value = (1, 0)

    streaming_consumer = IoTStreamingConsumer(
        config=cfg,
        kafka_consumer=mock_consumer,
        dlq_producer=mock_dlq_producer,
        warehouse=mock_warehouse,
        schema_manager=mgr,
    )

    result = streaming_consumer.process_once()
    assert result is not None
    assert result.persisted_count == 1
    mock_warehouse.write_batch.assert_called_once()
    mock_consumer.commit.assert_called_once()
    committed_offsets = mock_consumer.commit.call_args.kwargs["offsets"]
    assert committed_offsets[0].offset == 42
