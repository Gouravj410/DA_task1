"""Business-rule data quality validation for IoT sensor payloads."""

from __future__ import annotations

import re
from collections import OrderedDict
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from src.config import DataQualityConfig

REQUIRED_FIELDS = ("event_id", "device_id", "timestamp", "temperature", "humidity")


@dataclass(frozen=True)
class DataQualityFailure:
    """Represents a single data quality rule violation."""

    rule: str
    category: str
    field: str
    message: str


@dataclass(frozen=True)
class DataQualityResult:
    """Aggregated data quality outcome for an event."""

    is_valid: bool
    failures: tuple[DataQualityFailure, ...] = field(default_factory=tuple)
    is_duplicate: bool = False

    @property
    def error_summary(self) -> str:
        return "; ".join(f"{f.category}({f.field}): {f.message}" for f in self.failures)


class DataQualityValidator:
    """Validates sensor payloads against business and data-quality rules."""

    def __init__(self, config: DataQualityConfig | None = None) -> None:
        self.config = config or DataQualityConfig()
        self._device_regex = re.compile(self.config.device_id_pattern)
        self._seen_event_ids: OrderedDict[str, None] = OrderedDict()

    def validate(self, payload: dict[str, Any], check_duplicates: bool = True) -> DataQualityResult:
        """Run all data quality checks on a decoded sensor payload."""
        failures: list[DataQualityFailure] = []
        is_duplicate = False

        # 1. Missing required fields
        for req in REQUIRED_FIELDS:
            val = payload.get(req)
            if val is None or (isinstance(val, str) and not val.strip()):
                failures.append(
                    DataQualityFailure(
                        rule="required_field",
                        category="missing_required_field",
                        field=req,
                        message=f"Required field '{req}' is missing or empty",
                    )
                )

        # 2. Duplicate event ID check
        event_id = payload.get("event_id")
        if isinstance(event_id, str) and event_id.strip():
            clean_id = event_id.strip()
            if check_duplicates:
                if clean_id in self._seen_event_ids:
                    is_duplicate = True
                    failures.append(
                        DataQualityFailure(
                            rule="unique_event_id",
                            category="duplicate_event_id",
                            field="event_id",
                            message=f"Duplicate event_id '{clean_id}' detected",
                        )
                    )
                else:
                    self._record_event_id(clean_id)
        elif event_id is not None:
            failures.append(
                DataQualityFailure(
                    rule="event_id_type",
                    category="invalid_data_type",
                    field="event_id",
                    message="event_id must be a non-empty string",
                )
            )

        # 3. Device identifier validation
        device_id = payload.get("device_id")
        if device_id is not None:
            if not isinstance(device_id, str) or not self._device_regex.match(device_id.strip()):
                failures.append(
                    DataQualityFailure(
                        rule="valid_device_id",
                        category="invalid_device_id",
                        field="device_id",
                        message=f"Invalid device_id '{device_id}' (must match {self.config.device_id_pattern})",
                    )
                )

        # 4. Timestamp validation
        ts = payload.get("timestamp")
        if ts is not None:
            if not self._is_valid_iso_timestamp(ts):
                failures.append(
                    DataQualityFailure(
                        rule="valid_timestamp",
                        category="invalid_timestamp",
                        field="timestamp",
                        message=f"Invalid ISO 8601 timestamp: {ts!r}",
                    )
                )

        # 5. Numeric type & range checks
        self._check_numeric_range(
            payload,
            field_name="temperature",
            min_val=self.config.min_temperature,
            max_val=self.config.max_temperature,
            required=True,
            failures=failures,
        )
        self._check_numeric_range(
            payload,
            field_name="humidity",
            min_val=self.config.min_humidity,
            max_val=self.config.max_humidity,
            required=True,
            failures=failures,
        )
        self._check_numeric_range(
            payload,
            field_name="battery_level",
            min_val=self.config.min_battery,
            max_val=self.config.max_battery,
            required=False,
            failures=failures,
        )
        self._check_numeric_range(
            payload,
            field_name="pressure",
            min_val=self.config.min_pressure,
            max_val=self.config.max_pressure,
            required=False,
            failures=failures,
        )
        self._check_optional_numeric(payload, "signal_strength", failures)

        # 6. Optional location type check
        location = payload.get("location")
        if location is not None and not isinstance(location, dict):
            failures.append(
                DataQualityFailure(
                    rule="location_type",
                    category="invalid_data_type",
                    field="location",
                    message=f"location must be an object or null, got {type(location).__name__}",
                )
            )

        return DataQualityResult(
            is_valid=len(failures) == 0,
            failures=tuple(failures),
            is_duplicate=is_duplicate,
        )

    def _record_event_id(self, event_id: str) -> None:
        self._seen_event_ids[event_id] = None
        if len(self._seen_event_ids) > self.config.dedup_cache_size:
            self._seen_event_ids.popitem(last=False)

    @staticmethod
    def _is_valid_iso_timestamp(value: Any) -> bool:
        if not isinstance(value, str) or not value.strip():
            return False
        raw = value.strip()
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        try:
            datetime.fromisoformat(raw)
            return True
        except ValueError:
            return False

    @staticmethod
    def _is_number(value: Any) -> bool:
        return isinstance(value, (int, float)) and not isinstance(value, bool)

    def _check_numeric_range(
        self,
        payload: dict[str, Any],
        field_name: str,
        min_val: float,
        max_val: float,
        required: bool,
        failures: list[DataQualityFailure],
    ) -> None:
        val = payload.get(field_name)
        if val is None:
            return
        if not self._is_number(val):
            failures.append(
                DataQualityFailure(
                    rule=f"{field_name}_type",
                    category="invalid_data_type",
                    field=field_name,
                    message=f"{field_name} must be numeric, got {type(val).__name__}",
                )
            )
            return
        if float(val) < min_val or float(val) > max_val:
            failures.append(
                DataQualityFailure(
                    rule=f"{field_name}_range",
                    category="out_of_range",
                    field=field_name,
                    message=f"{field_name}={val} is outside valid range [{min_val}, {max_val}]",
                )
            )

    def _check_optional_numeric(
        self,
        payload: dict[str, Any],
        field_name: str,
        failures: list[DataQualityFailure],
    ) -> None:
        val = payload.get(field_name)
        if val is not None and not self._is_number(val):
            failures.append(
                DataQualityFailure(
                    rule=f"{field_name}_type",
                    category="invalid_data_type",
                    field=field_name,
                    message=f"{field_name} must be numeric, got {type(val).__name__}",
                )
            )
