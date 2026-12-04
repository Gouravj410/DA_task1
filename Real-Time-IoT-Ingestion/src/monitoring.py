"""Structured JSON logging and Prometheus metrics for pipeline monitoring."""

from __future__ import annotations

import json
import logging
import sys
from datetime import datetime, timezone
from typing import Any

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, start_http_server


class JsonLogFormatter(logging.Formatter):
    """Formats log records as single-line structured JSON."""

    _RESERVED = {
        "name",
        "msg",
        "args",
        "levelname",
        "levelno",
        "pathname",
        "filename",
        "module",
        "exc_info",
        "exc_text",
        "stack_info",
        "lineno",
        "funcName",
        "created",
        "msecs",
        "relativeCreated",
        "thread",
        "threadName",
        "processName",
        "process",
        "message",
        "asctime",
    }

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for key, val in record.__dict__.items():
            if key not in self._RESERVED and not key.startswith("_"):
                payload[key] = val
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def configure_logging(level: str = "INFO") -> None:
    """Configure root logger with structured JSON output."""
    root = logging.getLogger()
    root.setLevel(getattr(logging, level.upper(), logging.INFO))
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonLogFormatter())
    root.handlers = [handler]


class PipelineMetrics:
    """Encapsulates Prometheus metrics and in-memory counters for the pipeline."""

    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry or CollectorRegistry()

        # Pipeline Metrics
        self.messages_consumed = Counter(
            "iot_messages_consumed_total",
            "Total Kafka messages consumed",
            registry=self.registry,
        )
        self.messages_processed = Counter(
            "iot_messages_processed_total",
            "Total messages successfully processed and persisted",
            registry=self.registry,
        )
        self.messages_rejected = Counter(
            "iot_messages_rejected_total",
            "Total messages rejected and routed to DLQ",
            registry=self.registry,
        )
        self.messages_duplicate = Counter(
            "iot_messages_duplicate_total",
            "Total duplicate event_id messages detected",
            registry=self.registry,
        )
        self.processing_errors = Counter(
            "iot_processing_errors_total",
            "Total unexpected processing errors",
            registry=self.registry,
        )
        self.processing_duration = Histogram(
            "iot_processing_duration_seconds",
            "Processing duration in seconds per batch or message",
            registry=self.registry,
        )
        self.current_batch_size = Gauge(
            "iot_current_batch_size",
            "Current number of messages buffered in micro-batch",
            registry=self.registry,
        )

        # Schema Metrics
        self.current_schema_version = Gauge(
            "iot_current_schema_version",
            "Most recently observed active schema version",
            registry=self.registry,
        )
        self.schema_version_changes = Counter(
            "iot_schema_version_changes_total",
            "Total number of schema version transitions observed",
            registry=self.registry,
        )
        self.schema_compatibility_failures = Counter(
            "iot_schema_compatibility_failures_total",
            "Total schema validation or compatibility failures",
            registry=self.registry,
        )
        self.unknown_schema_events = Counter(
            "iot_unknown_schema_events_total",
            "Total events with unknown or unregistered schemas",
            registry=self.registry,
        )

        # Data Quality Metrics
        self.dq_failures = Counter(
            "iot_dq_failures_total",
            "Total data quality validation failures by category",
            ["category"],
            registry=self.registry,
        )

        # Lightweight in-memory mirror for fast programmatic inspection & testing
        self.counts: dict[str, Any] = {
            "consumed": 0,
            "processed": 0,
            "rejected": 0,
            "duplicate": 0,
            "errors": 0,
            "schema_version_changes": 0,
            "schema_compatibility_failures": 0,
            "unknown_schema_events": 0,
            "current_schema_version": 0,
            "current_batch_size": 0,
            "dq_failures": {},
        }

    def start_server(self, port: int = 8000) -> None:
        """Start the Prometheus HTTP metrics endpoint."""
        start_http_server(port, registry=self.registry)

    def inc_consumed(self, n: int = 1) -> None:
        self.messages_consumed.inc(n)
        self.counts["consumed"] += n

    def inc_processed(self, n: int = 1) -> None:
        self.messages_processed.inc(n)
        self.counts["processed"] += n

    def inc_rejected(self, n: int = 1) -> None:
        self.messages_rejected.inc(n)
        self.counts["rejected"] += n

    def inc_duplicate(self, n: int = 1) -> None:
        self.messages_duplicate.inc(n)
        self.counts["duplicate"] += n

    def inc_error(self, n: int = 1) -> None:
        self.processing_errors.inc(n)
        self.counts["errors"] += n

    def observe_duration(self, seconds: float) -> None:
        self.processing_duration.observe(seconds)

    def set_batch_size(self, size: int) -> None:
        self.current_batch_size.set(size)
        self.counts["current_batch_size"] = size

    def set_schema_version(self, version: int) -> None:
        self.current_schema_version.set(version)
        self.counts["current_schema_version"] = version

    def inc_schema_version_change(self) -> None:
        self.schema_version_changes.inc()
        self.counts["schema_version_changes"] += 1

    def inc_schema_compatibility_failure(self) -> None:
        self.schema_compatibility_failures.inc()
        self.counts["schema_compatibility_failures"] += 1

    def inc_unknown_schema_event(self) -> None:
        self.unknown_schema_events.inc()
        self.counts["unknown_schema_events"] += 1

    def inc_dq_failure(self, category: str) -> None:
        self.dq_failures.labels(category=category).inc()
        self.counts["dq_failures"][category] = self.counts["dq_failures"].get(category, 0) + 1

    def snapshot(self) -> dict[str, Any]:
        """Return a copy of current metric counts."""
        return dict(self.counts)
