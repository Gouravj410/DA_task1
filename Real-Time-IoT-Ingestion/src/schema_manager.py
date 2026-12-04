"""Confluent Schema Registry client and local schema management."""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import requests

from src.config import SchemaRegistryConfig

logger = logging.getLogger(__name__)


class SchemaRegistryError(Exception):
    """Raised when Schema Registry communication or registration fails."""


@dataclass(frozen=True)
class RegisteredSchema:
    """Represents a schema version registered in Confluent Schema Registry."""

    subject: str
    version: int
    schema_id: int
    schema: dict[str, Any]


class SchemaManager:
    """Manages JSON Schema registration, compatibility checks, and caching."""

    def __init__(self, config: SchemaRegistryConfig | None = None) -> None:
        self.config = config or SchemaRegistryConfig()
        self.base_url = self.config.url.rstrip("/")
        self.subject = self.config.subject
        self._session = requests.Session()
        self._session.headers.update({"Content-Type": "application/vnd.schemaregistry.v1+json"})

        self._by_id: dict[int, RegisteredSchema] = {}
        self._by_version: dict[int, RegisteredSchema] = {}
        self._latest_version: int | None = None
        self._last_refresh: float = 0.0

    def is_available(self, timeout: float = 3.0) -> bool:
        """Check whether Schema Registry is reachable."""
        try:
            resp = self._session.get(f"{self.base_url}/subjects", timeout=timeout)
            return resp.status_code == 200
        except requests.RequestException:
            return False

    def set_compatibility(self, mode: str | None = None, subject: str | None = None) -> dict[str, Any]:
        """Configure subject-level compatibility mode (e.g., BACKWARD)."""
        target_mode = mode or self.config.compatibility_mode
        target_subject = subject or self.subject
        url = f"{self.base_url}/config/{target_subject}"
        try:
            resp = self._session.put(url, json={"compatibility": target_mode}, timeout=5.0)
            resp.raise_for_status()
            logger.info(
                "Configured Schema Registry compatibility",
                extra={"subject": target_subject, "compatibility": target_mode},
            )
            return resp.json()
        except requests.RequestException as exc:
            raise SchemaRegistryError(
                f"Failed to set compatibility {target_mode} on {target_subject}: {exc}"
            ) from exc

    def get_compatibility(self, subject: str | None = None) -> str:
        """Fetch configured compatibility level for a subject."""
        target_subject = subject or self.subject
        url = f"{self.base_url}/config/{target_subject}"
        try:
            resp = self._session.get(url, timeout=5.0)
            if resp.status_code == 404:
                # Fall back to global compatibility config
                global_resp = self._session.get(f"{self.base_url}/config", timeout=5.0)
                global_resp.raise_for_status()
                return global_resp.json().get("compatibilityLevel", "BACKWARD")
            resp.raise_for_status()
            return resp.json().get("compatibilityLevel", "BACKWARD")
        except requests.RequestException as exc:
            raise SchemaRegistryError(f"Failed to get compatibility for {target_subject}: {exc}") from exc

    def check_compatibility(
        self, schema_dict: dict[str, Any], version: str | int = "latest", subject: str | None = None
    ) -> bool:
        """Test whether a schema is compatible with an existing registered version."""
        target_subject = subject or self.subject
        url = f"{self.base_url}/compatibility/subjects/{target_subject}/versions/{version}"
        payload = {"schemaType": "JSON", "schema": json.dumps(schema_dict)}
        try:
            resp = self._session.post(url, json=payload, timeout=5.0)
            if resp.status_code == 404:
                # Subject does not exist yet, so first version is always compatible
                return True
            resp.raise_for_status()
            return bool(resp.json().get("is_compatible", False))
        except requests.RequestException as exc:
            raise SchemaRegistryError(f"Compatibility check failed for {target_subject}: {exc}") from exc

    def register_schema(
        self, schema_dict: dict[str, Any], subject: str | None = None
    ) -> RegisteredSchema:
        """Register a JSON schema under the configured subject."""
        target_subject = subject or self.subject
        url = f"{self.base_url}/subjects/{target_subject}/versions"
        payload = {"schemaType": "JSON", "schema": json.dumps(schema_dict)}
        try:
            resp = self._session.post(url, json=payload, timeout=5.0)
            if resp.status_code == 409:
                raise SchemaRegistryError(
                    f"Schema incompatible with subject '{target_subject}': {resp.text}"
                )
            resp.raise_for_status()
            schema_id = int(resp.json()["id"])
            # Look up the version assigned to this schema
            version = self._lookup_version_by_schema(schema_dict, target_subject)
            registered = RegisteredSchema(
                subject=target_subject,
                version=version,
                schema_id=schema_id,
                schema=schema_dict,
            )
            self._cache_schema(registered)
            logger.info(
                "Registered JSON schema",
                extra={"subject": target_subject, "version": version, "schema_id": schema_id},
            )
            return registered
        except requests.RequestException as exc:
            raise SchemaRegistryError(f"Failed to register schema for {target_subject}: {exc}") from exc

    def _lookup_version_by_schema(self, schema_dict: dict[str, Any], subject: str) -> int:
        """Resolve the version number for a registered schema."""
        url = f"{self.base_url}/subjects/{subject}"
        payload = {"schemaType": "JSON", "schema": json.dumps(schema_dict)}
        resp = self._session.post(url, json=payload, timeout=5.0)
        resp.raise_for_status()
        return int(resp.json()["version"])

    def get_schema_by_id(self, schema_id: int) -> RegisteredSchema:
        """Fetch a registered schema by its global Schema Registry ID."""
        if schema_id in self._by_id and not self._cache_expired():
            return self._by_id[schema_id]

        url = f"{self.base_url}/schemas/ids/{schema_id}"
        try:
            resp = self._session.get(url, timeout=5.0)
            resp.raise_for_status()
            schema_dict = json.loads(resp.json()["schema"])
            # Attempt to resolve subject version if not cached
            version = self._resolve_version_for_id(schema_id)
            registered = RegisteredSchema(
                subject=self.subject,
                version=version,
                schema_id=schema_id,
                schema=schema_dict,
            )
            self._cache_schema(registered)
            return registered
        except requests.RequestException as exc:
            raise SchemaRegistryError(f"Failed to fetch schema id={schema_id}: {exc}") from exc

    def _resolve_version_for_id(self, schema_id: int) -> int:
        """Best-effort resolution of subject version for a global schema ID."""
        for cached in self._by_version.values():
            if cached.schema_id == schema_id:
                return cached.version
        try:
            self.refresh_versions()
            for cached in self._by_version.values():
                if cached.schema_id == schema_id:
                    return cached.version
        except SchemaRegistryError:
            pass
        return 1

    def get_schema_by_version(self, version: int | str = "latest") -> RegisteredSchema:
        """Fetch a registered schema by subject version number or 'latest'."""
        if isinstance(version, int) and version in self._by_version and not self._cache_expired():
            return self._by_version[version]
        if version == "latest" and self._latest_version in self._by_version and not self._cache_expired():
            return self._by_version[self._latest_version]

        url = f"{self.base_url}/subjects/{self.subject}/versions/{version}"
        try:
            resp = self._session.get(url, timeout=5.0)
            resp.raise_for_status()
            data = resp.json()
            registered = RegisteredSchema(
                subject=data["subject"],
                version=int(data["version"]),
                schema_id=int(data["id"]),
                schema=json.loads(data["schema"]),
            )
            self._cache_schema(registered)
            return registered
        except requests.RequestException as exc:
            raise SchemaRegistryError(
                f"Failed to fetch schema version={version} for {self.subject}: {exc}"
            ) from exc

    def refresh_versions(self) -> list[int]:
        """Fetch and cache all registered versions for the subject."""
        url = f"{self.base_url}/subjects/{self.subject}/versions"
        try:
            resp = self._session.get(url, timeout=5.0)
            if resp.status_code == 404:
                return []
            resp.raise_for_status()
            versions = sorted(int(v) for v in resp.json())
            for v in versions:
                if v not in self._by_version:
                    self.get_schema_by_version(v)
            if versions:
                self._latest_version = versions[-1]
            self._last_refresh = time.monotonic()
            return versions
        except requests.RequestException as exc:
            raise SchemaRegistryError(f"Failed to list versions for {self.subject}: {exc}") from exc

    def register_local_schemas(self, schemas_dir: Path | None = None) -> list[RegisteredSchema]:
        """Load and register all sensor_v*.json schemas from disk in version order."""
        target_dir = schemas_dir or self.config.schemas_dir
        schema_files = sorted(target_dir.glob("sensor_v*.json"))
        if not schema_files:
            raise SchemaRegistryError(f"No sensor_v*.json files found in {target_dir}")

        self.set_compatibility(self.config.compatibility_mode)
        registered: list[RegisteredSchema] = []
        for path in schema_files:
            schema_dict = json.loads(path.read_text(encoding="utf-8"))
            if not self.check_compatibility(schema_dict):
                raise SchemaRegistryError(
                    f"Schema {path.name} failed {self.config.compatibility_mode} compatibility check"
                )
            registered.append(self.register_schema(schema_dict))
        return registered

    def load_local_schemas(self, schemas_dir: Path | None = None) -> dict[int, RegisteredSchema]:
        """Load local schema files into memory without requiring a live Schema Registry."""
        target_dir = schemas_dir or self.config.schemas_dir
        schema_files = sorted(target_dir.glob("sensor_v*.json"))
        loaded: dict[int, RegisteredSchema] = {}
        for idx, path in enumerate(schema_files, start=1):
            schema_dict = json.loads(path.read_text(encoding="utf-8"))
            reg = RegisteredSchema(
                subject=self.subject,
                version=idx,
                schema_id=idx,
                schema=schema_dict,
            )
            self._cache_schema(reg)
            loaded[idx] = reg
        if loaded:
            self._latest_version = max(loaded.keys())
            self._last_refresh = time.monotonic()
        return loaded

    def get_all_cached_schemas(self) -> dict[int, RegisteredSchema]:
        """Return all currently cached schemas keyed by version."""
        return dict(self._by_version)

    def _cache_schema(self, reg: RegisteredSchema) -> None:
        self._by_id[reg.schema_id] = reg
        self._by_version[reg.version] = reg
        if self._latest_version is None or reg.version > self._latest_version:
            self._latest_version = reg.version
        self._last_refresh = time.monotonic()

    def _cache_expired(self) -> bool:
        return (time.monotonic() - self._last_refresh) > self.config.cache_ttl_seconds
