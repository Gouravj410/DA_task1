"""Schema drift detection and compatibility monitoring."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class DriftReport:
    """Describes schema drift observed on an incoming event."""

    previous_version: int | None
    current_version: int
    version_changed: bool
    new_fields: tuple[str, ...] = field(default_factory=tuple)
    missing_optional_fields: tuple[str, ...] = field(default_factory=tuple)
    is_compatible: bool = True
    message: str = ""


class DriftDetector:
    """Tracks active schema version and detects compatible/incompatible drift."""

    def __init__(self) -> None:
        self.current_version: int | None = None
        self.known_properties: set[str] = set()
        self.version_change_count: int = 0

    def inspect(
        self,
        payload: dict[str, Any],
        schema_version: int,
        schema: dict[str, Any],
    ) -> DriftReport:
        """Inspect an incoming validated event for schema version changes or new fields."""
        schema_props = set(schema.get("properties", {}).keys())
        required_props = set(schema.get("required", []))
        optional_props = schema_props - required_props
        payload_keys = set(payload.keys())

        previous_version = self.current_version
        version_changed = previous_version is not None and previous_version != schema_version
        new_fields = tuple(sorted(payload_keys - self.known_properties)) if self.known_properties else ()
        missing_optional = tuple(sorted(optional_props - payload_keys))

        if self.current_version is None:
            self.current_version = schema_version
            self.known_properties = set(schema_props)
            logger.info(
                "Initialized active schema version",
                extra={"schema_version": schema_version, "properties": sorted(schema_props)},
            )
            return DriftReport(
                previous_version=None,
                current_version=schema_version,
                version_changed=False,
                missing_optional_fields=missing_optional,
                is_compatible=True,
                message=f"Initialized at schema v{schema_version}",
            )

        if version_changed:
            self.version_change_count += 1
            if schema_version > previous_version:
                added_to_schema = sorted(schema_props - self.known_properties)
                self.known_properties.update(schema_props)
                self.current_version = schema_version
                msg = (
                    f"Compatible schema evolution detected: v{previous_version} -> v{schema_version}. "
                    f"New schema fields: {added_to_schema}"
                )
                logger.warning(
                    msg,
                    extra={
                        "previous_version": previous_version,
                        "current_version": schema_version,
                        "added_fields": added_to_schema,
                    },
                )
                return DriftReport(
                    previous_version=previous_version,
                    current_version=schema_version,
                    version_changed=True,
                    new_fields=tuple(added_to_schema),
                    missing_optional_fields=missing_optional,
                    is_compatible=True,
                    message=msg,
                )
            else:
                # Older schema event arriving after newer schema was seen (backward-compatible)
                msg = (
                    f"Older schema event v{schema_version} received while active is v{previous_version}; "
                    "processing safely with NULL/default optional fields"
                )
                logger.info(
                    msg,
                    extra={
                        "previous_version": previous_version,
                        "event_schema_version": schema_version,
                        "missing_optional_fields": list(missing_optional),
                    },
                )
                return DriftReport(
                    previous_version=previous_version,
                    current_version=schema_version,
                    version_changed=True,
                    missing_optional_fields=missing_optional,
                    is_compatible=True,
                    message=msg,
                )

        if new_fields:
            self.known_properties.update(new_fields)
            msg = f"Unknown/extra metadata fields detected in schema v{schema_version}: {list(new_fields)}"
            logger.warning(msg, extra={"schema_version": schema_version, "extra_fields": list(new_fields)})
            return DriftReport(
                previous_version=previous_version,
                current_version=schema_version,
                version_changed=False,
                new_fields=new_fields,
                missing_optional_fields=missing_optional,
                is_compatible=True,
                message=msg,
            )

        return DriftReport(
            previous_version=previous_version,
            current_version=schema_version,
            version_changed=False,
            missing_optional_fields=missing_optional,
            is_compatible=True,
        )

    def record_incompatible_drift(self, reason: str, schema_version: int | None = None) -> None:
        """Emit an error-level alert for incompatible schema changes."""
        logger.error(
            "Incompatible schema drift detected",
            extra={"schema_version": schema_version, "reason": reason},
        )
