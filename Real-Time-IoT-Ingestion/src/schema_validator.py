"""JSON Schema validation and Confluent wire-format deserialization."""

from __future__ import annotations

import json
import struct
from dataclasses import dataclass
from typing import Any

from jsonschema import Draft7Validator, FormatChecker, ValidationError

from src.schema_manager import RegisteredSchema, SchemaManager, SchemaRegistryError

CONFLUENT_MAGIC_BYTE = 0x00


class SchemaValidationError(Exception):
    """Raised when a message fails JSON decoding or JSON Schema validation."""

    def __init__(self, message: str, error_type: str = "SCHEMA_VALIDATION_ERROR", schema_version: int | None = None) -> None:
        super().__init__(message)
        self.error_type = error_type
        self.schema_version = schema_version


@dataclass(frozen=True)
class ValidatedEvent:
    """Result of decoding and validating an incoming Kafka message."""

    payload: dict[str, Any]
    schema_version: int
    schema_id: int
    schema: dict[str, Any]


class SchemaValidator:
    """Validates incoming raw bytes or dicts against registered JSON Schemas."""

    def __init__(self, schema_manager: SchemaManager) -> None:
        self.schema_manager = schema_manager
        self._validators: dict[int, Draft7Validator] = {}

    def _get_validator(self, reg_schema: RegisteredSchema) -> Draft7Validator:
        if reg_schema.schema_id not in self._validators:
            self._validators[reg_schema.schema_id] = Draft7Validator(
                reg_schema.schema,
                format_checker=FormatChecker(),
            )
        return self._validators[reg_schema.schema_id]

    def decode_raw_message(self, raw_bytes: bytes) -> tuple[dict[str, Any], int | None]:
        """Decode either Confluent wire-format bytes or plain UTF-8 JSON bytes."""
        if not raw_bytes:
            raise SchemaValidationError("Empty message payload", error_type="EMPTY_PAYLOAD")

        schema_id: int | None = None
        json_bytes = raw_bytes

        # Confluent wire format: 1 magic byte (0x00) + 4-byte big-endian schema ID
        if len(raw_bytes) >= 5 and raw_bytes[0] == CONFLUENT_MAGIC_BYTE:
            schema_id = struct.unpack(">I", raw_bytes[1:5])[0]
            json_bytes = raw_bytes[5:]

        try:
            payload = json.loads(json_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise SchemaValidationError(
                f"Invalid JSON payload: {exc}",
                error_type="JSON_PARSE_ERROR",
            ) from exc

        if not isinstance(payload, dict):
            raise SchemaValidationError(
                "JSON payload must be an object",
                error_type="INVALID_PAYLOAD_TYPE",
            )

        return payload, schema_id

    def validate_bytes(self, raw_bytes: bytes) -> ValidatedEvent:
        """Decode raw Kafka message bytes and validate against Schema Registry."""
        payload, schema_id = self.decode_raw_message(raw_bytes)
        return self.validate_payload(payload, schema_id=schema_id)

    def validate_payload(
        self, payload: dict[str, Any], schema_id: int | None = None
    ) -> ValidatedEvent:
        """Validate a decoded JSON dictionary against the appropriate registered schema."""
        reg_schema = self._resolve_schema(payload, schema_id)
        validator = self._get_validator(reg_schema)

        errors = sorted(validator.iter_errors(payload), key=lambda e: list(e.path))
        if errors:
            first = errors[0]
            path = ".".join(str(p) for p in first.path) or "<root>"
            raise SchemaValidationError(
                f"Schema v{reg_schema.version} validation failed at '{path}': {first.message}",
                error_type="SCHEMA_VALIDATION_ERROR",
                schema_version=reg_schema.version,
            )

        return ValidatedEvent(
            payload=payload,
            schema_version=reg_schema.version,
            schema_id=reg_schema.schema_id,
            schema=reg_schema.schema,
        )

    def _resolve_schema(
        self, payload: dict[str, Any], schema_id: int | None
    ) -> RegisteredSchema:
        """Resolve which registered schema version applies to this message."""
        if schema_id is not None:
            try:
                return self.schema_manager.get_schema_by_id(schema_id)
            except SchemaRegistryError as exc:
                raise SchemaValidationError(
                    f"Unknown schema_id={schema_id}: {exc}",
                    error_type="UNKNOWN_SCHEMA_ID",
                ) from exc

        # If payload carries an explicit schema_version hint, look it up
        explicit_version = payload.get("schema_version")
        if isinstance(explicit_version, int):
            try:
                return self.schema_manager.get_schema_by_version(explicit_version)
            except SchemaRegistryError as exc:
                raise SchemaValidationError(
                    f"Unknown schema_version={explicit_version}: {exc}",
                    error_type="UNKNOWN_SCHEMA_VERSION",
                    schema_version=explicit_version,
                ) from exc

        # Otherwise infer version by checking cached/registered schemas or latest
        cached = self.schema_manager.get_all_cached_schemas()
        if not cached:
            try:
                self.schema_manager.refresh_versions()
                cached = self.schema_manager.get_all_cached_schemas()
            except SchemaRegistryError as exc:
                raise SchemaValidationError(
                    f"Unable to load schemas from registry: {exc}",
                    error_type="SCHEMA_REGISTRY_UNAVAILABLE",
                ) from exc

        if not cached:
            raise SchemaValidationError(
                "No schemas registered in Schema Registry",
                error_type="NO_REGISTERED_SCHEMAS",
            )

        # Match the earliest version whose declared properties cover all known schema fields,
        # falling back to the latest registered schema for validation.
        payload_keys = set(payload.keys())
        for version in sorted(cached.keys()):
            reg = cached[version]
            props = set(reg.schema.get("properties", {}).keys())
            if payload_keys.issubset(props):
                return reg

        latest_version = max(cached.keys())
        return cached[latest_version]

    @staticmethod
    def encode_wire_format(payload: dict[str, Any], schema_id: int) -> bytes:
        """Encode a JSON payload using the Confluent Schema Registry 5-byte wire header."""
        header = struct.pack(">bI", CONFLUENT_MAGIC_BYTE, schema_id)
        body = json.dumps(payload).encode("utf-8")
        return header + body
