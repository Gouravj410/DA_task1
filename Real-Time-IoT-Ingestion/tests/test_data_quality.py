"""Tests for business-rule data quality validation."""

from __future__ import annotations

from src.config import DataQualityConfig
from src.data_quality import DataQualityValidator


def test_valid_payload_passes_quality_checks() -> None:
    dq = DataQualityValidator(DataQualityConfig())
    result = dq.validate(
        {
            "event_id": "evt_valid_1",
            "device_id": "sensor_101",
            "timestamp": "2026-12-04T10:00:00Z",
            "temperature": 25.0,
            "humidity": 55.0,
            "pressure": 1012.0,
            "battery_level": 80.0,
        }
    )
    assert result.is_valid is True
    assert result.failures == ()
    assert result.is_duplicate is False


def test_missing_required_fields_detected() -> None:
    dq = DataQualityValidator(DataQualityConfig())
    result = dq.validate({"event_id": "evt_missing", "device_id": "sensor_101"})
    assert result.is_valid is False
    categories = {f.category for f in result.failures}
    assert "missing_required_field" in categories


def test_out_of_range_sensor_values_detected() -> None:
    dq = DataQualityValidator(DataQualityConfig())
    result = dq.validate(
        {
            "event_id": "evt_range",
            "device_id": "sensor_101",
            "timestamp": "2026-12-04T10:00:00Z",
            "temperature": 250.0,
            "humidity": 120.0,
            "battery_level": -5.0,
        }
    )
    assert result.is_valid is False
    fields = {f.field for f in result.failures}
    assert fields == {"temperature", "humidity", "battery_level"}


def test_invalid_timestamp_and_device_id_detected() -> None:
    dq = DataQualityValidator(DataQualityConfig())
    result = dq.validate(
        {
            "event_id": "evt_bad_meta",
            "device_id": "bad device!",
            "timestamp": "31-99-2026",
            "temperature": 22.0,
            "humidity": 45.0,
        }
    )
    assert result.is_valid is False
    categories = {f.category for f in result.failures}
    assert "invalid_device_id" in categories
    assert "invalid_timestamp" in categories


def test_duplicate_event_id_detected() -> None:
    dq = DataQualityValidator(DataQualityConfig())
    payload = {
        "event_id": "evt_dup_1",
        "device_id": "sensor_101",
        "timestamp": "2026-12-04T10:00:00Z",
        "temperature": 22.0,
        "humidity": 45.0,
    }
    first = dq.validate(payload)
    second = dq.validate(payload)
    assert first.is_valid is True
    assert second.is_valid is False
    assert second.is_duplicate is True
    assert second.failures[0].category == "duplicate_event_id"
