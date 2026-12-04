"""PostgreSQL warehouse client with micro-batch UPSERT and bounded retries."""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg2
from psycopg2.extras import Json, execute_values

from src.config import BASE_DIR, PostgresConfig
from src.transformer import NormalizedSensorReading

logger = logging.getLogger(__name__)


class DatabaseWriteError(Exception):
    """Raised when PostgreSQL write fails after bounded retries."""


@dataclass(frozen=True)
class PipelineAuditEvent:
    """Represents a lifecycle or error audit record for `pipeline_events`."""

    event_id: str | None
    event_type: str
    schema_version: int | None
    event_timestamp: datetime
    error_message: str | None
    processing_status: str


class PostgresWarehouse:
    """Manages PostgreSQL connections, schema initialization, and idempotent batch writes."""

    UPSERT_READINGS_SQL = """
        INSERT INTO iot_sensor_readings (
            event_id,
            device_id,
            event_timestamp,
            temperature,
            humidity,
            pressure,
            battery_level,
            firmware_version,
            signal_strength,
            location,
            extra_metadata,
            schema_version,
            ingestion_timestamp,
            source_topic,
            processing_status
        ) VALUES %s
        ON CONFLICT (event_id) DO NOTHING
        RETURNING event_id
    """

    INSERT_AUDIT_SQL = """
        INSERT INTO pipeline_events (
            event_id,
            event_type,
            schema_version,
            event_timestamp,
            error_message,
            processing_status
        ) VALUES %s
    """

    def __init__(self, config: PostgresConfig | None = None) -> None:
        self.config = config or PostgresConfig()
        self._conn: Any = None

    def connect(self) -> Any:
        """Establish or reuse a PostgreSQL connection."""
        if self._conn is not None and getattr(self._conn, "closed", 1) == 0:
            return self._conn
        self._conn = psycopg2.connect(self.config.dsn)
        self._conn.autocommit = False
        return self._conn

    def close(self) -> None:
        """Close the PostgreSQL connection cleanly."""
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None

    def _reset_connection(self) -> None:
        self.close()

    def initialize_schema(self, init_sql_path: Path | None = None) -> None:
        """Create warehouse tables and indexes if they do not already exist."""
        sql_path = init_sql_path or (BASE_DIR / "database" / "init.sql")
        ddl = sql_path.read_text(encoding="utf-8")

        def _op(conn: Any) -> None:
            with conn.cursor() as cur:
                cur.execute(ddl)
            conn.commit()

        self._execute_with_retry("initialize_schema", _op)
        logger.info("Initialized PostgreSQL warehouse tables", extra={"sql_path": str(sql_path)})

    def write_batch(
        self,
        readings: list[NormalizedSensorReading],
        audit_events: list[PipelineAuditEvent] | None = None,
    ) -> tuple[int, int]:
        """
        Persist a micro-batch of readings and audit events in a single transaction.

        Returns:
            Tuple of (inserted_count, duplicate_skipped_count).
        """
        if not readings and not audit_events:
            return 0, 0

        def _op(conn: Any) -> tuple[int, int]:
            inserted_count = 0
            duplicate_count = 0

            with conn.cursor() as cur:
                if readings:
                    rows = [
                        (
                            r.event_id,
                            r.device_id,
                            r.event_timestamp,
                            r.temperature,
                            r.humidity,
                            r.pressure,
                            r.battery_level,
                            r.firmware_version,
                            r.signal_strength,
                            Json(r.location) if r.location is not None else None,
                            Json(r.extra_metadata) if r.extra_metadata is not None else None,
                            r.schema_version,
                            r.ingestion_timestamp,
                            r.source_topic,
                            r.processing_status,
                        )
                        for r in readings
                    ]
                    returned = execute_values(
                        cur,
                        self.UPSERT_READINGS_SQL,
                        rows,
                        fetch=True,
                    )
                    inserted_count = len(returned)
                    duplicate_count = len(readings) - inserted_count

                if audit_events:
                    audit_rows = [
                        (
                            a.event_id,
                            a.event_type,
                            a.schema_version,
                            a.event_timestamp,
                            a.error_message,
                            a.processing_status,
                        )
                        for a in audit_events
                    ]
                    execute_values(cur, self.INSERT_AUDIT_SQL, audit_rows)

            conn.commit()
            return inserted_count, duplicate_count

        return self._execute_with_retry("write_batch", _op)

    def _execute_with_retry(self, op_name: str, fn: Any) -> Any:
        """Execute a database operation with bounded exponential-backoff retries."""
        last_exc: Exception | None = None
        max_attempts = max(1, self.config.max_retries)

        for attempt in range(1, max_attempts + 1):
            try:
                conn = self.connect()
                return fn(conn)
            except (psycopg2.OperationalError, psycopg2.InterfaceError) as exc:
                last_exc = exc
                logger.warning(
                    "Transient PostgreSQL error during %s (attempt %d/%d): %s",
                    op_name,
                    attempt,
                    max_attempts,
                    exc,
                )
                self._reset_connection()
                if attempt < max_attempts:
                    time.sleep(self.config.retry_backoff_seconds * (2 ** (attempt - 1)))
            except Exception as exc:
                if self._conn is not None:
                    try:
                        self._conn.rollback()
                    except Exception:
                        pass
                raise DatabaseWriteError(f"Non-retryable PostgreSQL error in {op_name}: {exc}") from exc

        raise DatabaseWriteError(
            f"PostgreSQL operation '{op_name}' failed after {max_attempts} attempts: {last_exc}"
        ) from last_exc


def make_audit_event(
    event_id: str | None,
    event_type: str,
    processing_status: str,
    schema_version: int | None = None,
    error_message: str | None = None,
) -> PipelineAuditEvent:
    """Helper to construct a UTC-stamped PipelineAuditEvent."""
    return PipelineAuditEvent(
        event_id=event_id,
        event_type=event_type,
        schema_version=schema_version,
        event_timestamp=datetime.now(timezone.utc),
        error_message=error_message,
        processing_status=processing_status,
    )
