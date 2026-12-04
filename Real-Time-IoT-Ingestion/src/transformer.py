"""Data normalization, type casting, and enrichment for IoT sensor events."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import numpy as np
import pandas as pd
from pydantic import BaseModel, ConfigDict, Field

KNOWN_FIELDS = {
    "event_id",
    "device_id",
    "timestamp",
    "temperature",
    "humidity",
    "pressure",
    "battery_level",
    "firmware_version",
    "signal_strength",
    "location",
    "schema_version",
}


class TransformationError(Exception):
    """Raised when an event cannot be normalized or cast into the target model."""


class NormalizedSensorReading(BaseModel):
    """Analytics-ready normalized IoT sensor reading."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    event_id: str = Field(..., min_length=1)
    device_id: str = Field(..., min_length=1)
    event_timestamp: datetime
    temperature: float
    humidity: float
    pressure: float | None = None
    battery_level: float | None = None
    firmware_version: str | None = None
    signal_strength: float | None = None
    location: dict[str, Any] | None = None
    extra_metadata: dict[str, Any] | None = None
    schema_version: int
    ingestion_timestamp: datetime
    source_topic: str
    processing_status: str = "PROCESSED"


def parse_utc_timestamp(value: Any) -> datetime:
    """Parse an ISO 8601 string or datetime into a timezone-aware UTC datetime."""
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str):
        raw = value.strip()
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(raw)
        except ValueError as exc:
            raise TransformationError(f"Invalid ISO 8601 timestamp: {value!r}") from exc
    else:
        raise TransformationError(f"Timestamp must be ISO 8601 string or datetime, got {type(value).__name__}")

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt


def _to_optional_float(value: Any, field_name: str) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise TransformationError(f"Field '{field_name}' cannot be boolean")
    try:
        result = float(value)
    except (TypeError, ValueError) as exc:
        raise TransformationError(f"Field '{field_name}' must be numeric, got {value!r}") from exc
    if np.isnan(result) or np.isinf(result):
        raise TransformationError(f"Field '{field_name}' cannot be NaN or Inf")
    return result


def _to_required_float(value: Any, field_name: str) -> float:
    result = _to_optional_float(value, field_name)
    if result is None:
        raise TransformationError(f"Required field '{field_name}' cannot be null")
    return result


def _to_optional_str(value: Any) -> str | None:
    if value is None:
        return None
    cleaned = str(value).strip()
    return cleaned if cleaned else None


class SensorTransformer:
    """Normalizes raw IoT sensor JSON payloads into analytics-ready records."""

    def __init__(self, source_topic: str = "iot-sensor-events") -> None:
        self.source_topic = source_topic

    def transform(
        self,
        payload: dict[str, Any],
        schema_version: int,
        source_topic: str | None = None,
        ingestion_timestamp: datetime | None = None,
    ) -> NormalizedSensorReading:
        """Transform a validated JSON dictionary into a NormalizedSensorReading."""
        if not isinstance(payload, dict):
            raise TransformationError("Payload must be a JSON object")

        event_id = str(payload.get("event_id", "")).strip()
        if not event_id:
            raise TransformationError("Missing or empty 'event_id'")

        raw_device_id = payload.get("device_id")
        if raw_device_id is None or not str(raw_device_id).strip():
            raise TransformationError("Missing or empty 'device_id'")
        device_id = str(raw_device_id).strip().lower()

        event_timestamp = parse_utc_timestamp(payload.get("timestamp"))
        temperature = _to_required_float(payload.get("temperature"), "temperature")
        humidity = _to_required_float(payload.get("humidity"), "humidity")

        pressure = _to_optional_float(payload.get("pressure"), "pressure")
        battery_level = _to_optional_float(payload.get("battery_level"), "battery_level")
        firmware_version = _to_optional_str(payload.get("firmware_version"))
        signal_strength = _to_optional_float(payload.get("signal_strength"), "signal_strength")

        raw_location = payload.get("location")
        if raw_location is not None and not isinstance(raw_location, dict):
            raise TransformationError(f"Field 'location' must be an object or null, got {type(raw_location).__name__}")

        extra_keys = {k: v for k, v in payload.items() if k not in KNOWN_FIELDS}
        extra_metadata = extra_keys if extra_keys else None

        ingest_ts = ingestion_timestamp or datetime.now(timezone.utc)
        if ingest_ts.tzinfo is None:
            ingest_ts = ingest_ts.replace(tzinfo=timezone.utc)

        return NormalizedSensorReading(
            event_id=event_id,
            device_id=device_id,
            event_timestamp=event_timestamp,
            temperature=temperature,
            humidity=humidity,
            pressure=pressure,
            battery_level=battery_level,
            firmware_version=firmware_version,
            signal_strength=signal_strength,
            location=raw_location,
            extra_metadata=extra_metadata,
            schema_version=schema_version,
            ingestion_timestamp=ingest_ts,
            source_topic=source_topic or self.source_topic,
            processing_status="PROCESSED",
        )

    @staticmethod
    def to_dataframe(readings: list[NormalizedSensorReading]) -> pd.DataFrame:
        """Convert a micro-batch of NormalizedSensorReading objects into a typed DataFrame."""
        if not readings:
            return pd.DataFrame(
                columns=[
                    "event_id",
                    "device_id",
                    "event_timestamp",
                    "temperature",
                    "humidity",
                    "pressure",
                    "battery_level",
                    "firmware_version",
                    "signal_strength",
                    "location",
                    "extra_metadata",
                    "schema_version",
                    "ingestion_timestamp",
                    "source_topic",
                    "processing_status",
                ]
            )
        rows = [r.model_dump() for r in readings]
        df = pd.DataFrame(rows)
        for col in ("temperature", "humidity", "pressure", "battery_level", "signal_strength"):
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")
        df["schema_version"] = df["schema_version"].astype("int64")
        return df
