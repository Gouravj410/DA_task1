"""Tests for JSON Schema evolution, Schema Registry compatibility, and drift detection."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from src.config import SchemaRegistryConfig
from src.drift_detector import DriftDetector
from src.schema_manager import SchemaManager
from src.schema_validator import SchemaValidationError, SchemaValidator

SCHEMAS_DIR = Path(__file__).resolve().parent.parent / "schemas"


@pytest.fixture
def local_schema_manager() -> SchemaManager:
    mgr = SchemaManager(SchemaRegistryConfig(schemas_dir=SCHEMAS_DIR))
    mgr.load_local_schemas(SCHEMAS_DIR)
    return mgr


def test_v1_message_validation(local_schema_manager: SchemaManager) -> None:
    validator = SchemaValidator(local_schema_manager)
    payload = {
        "event_id": "evt_001",
        "device_id": "sensor_101",
        "timestamp": "2026-12-04T10:30:00Z",
        "temperature": 28.5,
        "humidity": 65.2,
    }
    validated = validator.validate_payload(payload)
    assert validated.schema_version == 1
    assert validated.payload["event_id"] == "evt_001"


def test_v2_message_validation_and_missing_optional_fields(local_schema_manager: SchemaManager) -> None:
    validator = SchemaValidator(local_schema_manager)
    payload_v2 = {
        "event_id": "evt_002",
        "device_id": "sensor_102",
        "timestamp": "2026-12-04T10:31:00Z",
        "temperature": 24.0,
        "humidity": 55.0,
        "pressure": 1012.4,
        "battery_level": 87.0,
    }
    validated = validator.validate_payload(payload_v2)
    assert validated.schema_version == 2

    # V2 message omitting optional battery_level should still validate cleanly
    payload_partial = {
        "event_id": "evt_002b",
        "device_id": "sensor_102",
        "timestamp": "2026-12-04T10:31:05Z",
        "temperature": 24.5,
        "humidity": 56.0,
        "pressure": 1011.8,
    }
    validated_partial = validator.validate_payload(payload_partial)
    assert validated_partial.schema_version == 2


def test_v3_message_validation_and_wire_format(local_schema_manager: SchemaManager) -> None:
    validator = SchemaValidator(local_schema_manager)
    payload_v3 = {
        "event_id": "evt_003",
        "device_id": "sensor_103",
        "timestamp": "2026-12-04T10:32:00Z",
        "temperature": 26.8,
        "humidity": 61.5,
        "pressure": 1011.9,
        "battery_level": 92.5,
        "firmware_version": "v3.2.0",
        "signal_strength": -54.2,
        "location": {
            "latitude": 34.0522,
            "longitude": -118.2437,
            "facility": "plant-south",
            "zone": "turbine-1",
        },
    }
    raw = SchemaValidator.encode_wire_format(payload_v3, schema_id=3)
    validated = validator.validate_bytes(raw)
    assert validated.schema_version == 3
    assert validated.schema_id == 3
    assert validated.payload["firmware_version"] == "v3.2.0"


def test_incompatible_field_type_rejected(local_schema_manager: SchemaManager) -> None:
    validator = SchemaValidator(local_schema_manager)
    bad_payload = {
        "event_id": "evt_bad",
        "device_id": "sensor_101",
        "timestamp": "2026-12-04T10:30:00Z",
        "temperature": "hot",
        "humidity": 65.2,
    }
    with pytest.raises(SchemaValidationError) as exc_info:
        validator.validate_payload(bad_payload)
    assert exc_info.value.error_type == "SCHEMA_VALIDATION_ERROR"


def test_malformed_json_rejected(local_schema_manager: SchemaManager) -> None:
    validator = SchemaValidator(local_schema_manager)
    with pytest.raises(SchemaValidationError) as exc_info:
        validator.validate_bytes(b"{not-valid-json")
    assert exc_info.value.error_type == "JSON_PARSE_ERROR"


def test_schema_registry_compatibility_checks(monkeypatch: pytest.MonkeyPatch) -> None:
    mgr = SchemaManager(SchemaRegistryConfig(schemas_dir=SCHEMAS_DIR))
    v2_schema = json.loads((SCHEMAS_DIR / "sensor_v2.json").read_text(encoding="utf-8"))
    incompatible_schema = {
        "type": "object",
        "required": ["event_id"],
        "properties": {"event_id": {"type": "integer"}},
    }

    mock_session = MagicMock()
    compat_ok = MagicMock(status_code=200)
    compat_ok.json.return_value = {"is_compatible": True}
    compat_fail = MagicMock(status_code=200)
    compat_fail.json.return_value = {"is_compatible": False}
    mock_session.post.side_effect = [compat_ok, compat_fail]
    monkeypatch.setattr(mgr, "_session", mock_session)

    assert mgr.check_compatibility(v2_schema) is True
    assert mgr.check_compatibility(incompatible_schema) is False


def test_drift_detector_tracks_compatible_evolution(local_schema_manager: SchemaManager) -> None:
    detector = DriftDetector()
    schemas = local_schema_manager.get_all_cached_schemas()

    r1 = detector.inspect(
        {"event_id": "e1", "device_id": "s1", "timestamp": "2026-12-04T10:00:00Z", "temperature": 22.0, "humidity": 50.0},
        schema_version=1,
        schema=schemas[1].schema,
    )
    assert r1.version_changed is False
    assert r1.current_version == 1

    r2 = detector.inspect(
        {
            "event_id": "e2",
            "device_id": "s1",
            "timestamp": "2026-12-04T10:01:00Z",
            "temperature": 22.5,
            "humidity": 51.0,
            "pressure": 1012.0,
        },
        schema_version=2,
        schema=schemas[2].schema,
    )
    assert r2.version_changed is True
    assert r2.previous_version == 1
    assert r2.current_version == 2
    assert set(r2.new_fields) == {"pressure", "battery_level"}
    assert r2.missing_optional_fields == ("battery_level",)
