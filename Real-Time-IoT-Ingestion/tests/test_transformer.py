"""Tests for data normalization, type casting, UTC conversion, and enrichment."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from src.transformer import SensorTransformer, TransformationError


def test_transform_normalizes_fields_and_utc_timestamp() -> None:
    transformer = SensorTransformer(source_topic="iot-sensor-events")
    ingest_ts = datetime(2026, 12, 4, 12, 0, 0, tzinfo=timezone.utc)

    payload = {
        "event_id": " evt_100 ",
        "device_id": " SENSOR_101 ",
        "timestamp": "2026-12-04T15:30:00+05:30",
        "temperature": "27.5",
        "humidity": 60,
        "extra_tag": "roof-unit",
    }
    reading = transformer.transform(payload, schema_version=1, ingestion_timestamp=ingest_ts)

    assert reading.event_id == "evt_100"
    assert reading.device_id == "sensor_101"
    assert reading.event_timestamp == datetime(2026, 12, 4, 10, 0, 0, tzinfo=timezone.utc)
    assert isinstance(reading.temperature, float)
    assert reading.temperature == 27.5
    assert isinstance(reading.humidity, float)
    assert reading.pressure is None
    assert reading.battery_level is None
    assert reading.firmware_version is None
    assert reading.signal_strength is None
    assert reading.location is None
    assert reading.extra_metadata == {"extra_tag": "roof-unit"}
    assert reading.schema_version == 1
    assert reading.ingestion_timestamp == ingest_ts
    assert reading.source_topic == "iot-sensor-events"
    assert reading.processing_status == "PROCESSED"


def test_transform_v3_with_all_optional_fields_and_dataframe() -> None:
    transformer = SensorTransformer()
    payload = {
        "event_id": "evt_200",
        "device_id": "sensor_103",
        "timestamp": "2026-12-04T10:32:00Z",
        "temperature": 25.2,
        "humidity": 58.4,
        "pressure": 1013.2,
        "battery_level": 91,
        "firmware_version": " v3.2.0 ",
        "signal_strength": -58,
        "location": {"facility": "plant-south", "zone": "turbine-1"},
    }
    reading = transformer.transform(payload, schema_version=3)
    assert reading.firmware_version == "v3.2.0"
    assert reading.signal_strength == -58.0
    assert reading.location == {"facility": "plant-south", "zone": "turbine-1"}

    df = SensorTransformer.to_dataframe([reading])
    assert len(df) == 1
    assert df.loc[0, "event_id"] == "evt_200"
    assert str(df["temperature"].dtype) == "float64"


def test_transform_rejects_invalid_timestamp_and_boolean_values() -> None:
    transformer = SensorTransformer()
    with pytest.raises(TransformationError):
        transformer.transform(
            {
                "event_id": "evt_bad_ts",
                "device_id": "sensor_101",
                "timestamp": "not-a-timestamp",
                "temperature": 22.0,
                "humidity": 50.0,
            },
            schema_version=1,
        )

    with pytest.raises(TransformationError):
        transformer.transform(
            {
                "event_id": "evt_bad_bool",
                "device_id": "sensor_101",
                "timestamp": "2026-12-04T10:00:00Z",
                "temperature": True,
                "humidity": 50.0,
            },
            schema_version=1,
        )
