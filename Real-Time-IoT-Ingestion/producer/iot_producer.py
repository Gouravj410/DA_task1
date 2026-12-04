"""Simulated IoT sensor event producer publishing JSON events to Apache Kafka."""

from __future__ import annotations

import json
import logging
import random
import signal
import time
import uuid
from datetime import datetime, timezone
from typing import Any

from confluent_kafka import Producer

from src.config import KafkaConfig, SchemaRegistryConfig
from src.schema_manager import SchemaManager, SchemaRegistryError
from src.schema_validator import SchemaValidator

logger = logging.getLogger(__name__)

DEFAULT_DEVICES = [
    {"device_id": "sensor_101", "facility": "plant-north", "zone": "boiler-a", "lat": 37.7749, "lon": -122.4194},
    {"device_id": "sensor_102", "facility": "plant-north", "zone": "cooling-b", "lat": 37.7752, "lon": -122.4188},
    {"device_id": "sensor_103", "facility": "plant-south", "zone": "turbine-1", "lat": 34.0522, "lon": -118.2437},
    {"device_id": "sensor_104", "facility": "plant-east", "zone": "storage-c", "lat": 40.7128, "lon": -74.0060},
    {"device_id": "sensor_105", "facility": "plant-west", "zone": "assembly-2", "lat": 47.6062, "lon": -122.3321},
]


class IoTSensorProducer:
    """Generates realistic multi-version IoT sensor events and publishes to Kafka."""

    def __init__(
        self,
        kafka_config: KafkaConfig | None = None,
        registry_config: SchemaRegistryConfig | None = None,
        use_wire_format: bool = True,
        kafka_producer: Any = None,
        schema_manager: SchemaManager | None = None,
    ) -> None:
        self.kafka_config = kafka_config or KafkaConfig()
        self.registry_config = registry_config or SchemaRegistryConfig()
        self.use_wire_format = use_wire_format
        self.schema_manager = schema_manager or SchemaManager(self.registry_config)
        self._producer = kafka_producer or Producer(
            {
                "bootstrap.servers": self.kafka_config.bootstrap_servers,
                "acks": "all",
                "retries": 3,
            }
        )
        self._running = True
        self._schema_ids: dict[int, int] = {}

    def stop(self) -> None:
        """Signal the producer loop to stop gracefully."""
        self._running = False

    def load_schema_ids(self) -> None:
        """Resolve schema IDs from Schema Registry for versions 1, 2, and 3."""
        if not self.use_wire_format:
            return
        try:
            versions = self.schema_manager.refresh_versions()
            for v in versions:
                reg = self.schema_manager.get_schema_by_version(v)
                self._schema_ids[v] = reg.schema_id
            logger.info("Loaded schema IDs from registry", extra={"schema_ids": self._schema_ids})
        except SchemaRegistryError as exc:
            logger.warning(
                "Could not load schema IDs from Schema Registry (%s); falling back to plain JSON",
                exc,
            )
            self.use_wire_format = False

    @staticmethod
    def generate_event(schema_version: int = 1, device_info: dict[str, Any] | None = None) -> dict[str, Any]:
        """Generate a realistic IoT sensor event for schema version 1, 2, or 3."""
        device = device_info or random.choice(DEFAULT_DEVICES)
        event: dict[str, Any] = {
            "event_id": f"evt_{uuid.uuid4().hex[:12]}",
            "device_id": device["device_id"],
            "timestamp": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "temperature": round(random.uniform(18.0, 36.5), 2),
            "humidity": round(random.uniform(30.0, 85.0), 2),
        }

        if schema_version >= 2:
            event["pressure"] = round(random.uniform(995.0, 1025.0), 2)
            event["battery_level"] = round(random.uniform(15.0, 100.0), 1)

        if schema_version >= 3:
            event["firmware_version"] = random.choice(["v3.1.0", "v3.1.2", "v3.2.0"])
            event["signal_strength"] = round(random.uniform(-85.0, -42.0), 1)
            event["location"] = {
                "latitude": device["lat"],
                "longitude": device["lon"],
                "facility": device["facility"],
                "zone": device["zone"],
            }

        return event

    @staticmethod
    def generate_incompatible_event() -> dict[str, Any]:
        """Generate an intentionally invalid/incompatible event for DLQ testing."""
        return {
            "event_id": f"evt_bad_{uuid.uuid4().hex[:8]}",
            "device_id": "sensor_101",
            "timestamp": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "temperature": "not-a-number",  # Incompatible type (string instead of number)
            "humidity": 150.0,  # Out-of-range humidity
        }

    def serialize_event(self, event: dict[str, Any], schema_version: int) -> bytes:
        """Serialize event as Confluent wire format or plain UTF-8 JSON."""
        if self.use_wire_format and schema_version in self._schema_ids:
            return SchemaValidator.encode_wire_format(event, self._schema_ids[schema_version])
        return json.dumps(event).encode("utf-8")

    def publish_event(self, event: dict[str, Any], schema_version: int = 1) -> None:
        """Publish a single event to the configured Kafka topic."""
        raw_bytes = self.serialize_event(event, schema_version)
        key = str(event.get("device_id", "unknown")).encode("utf-8")

        def _delivery_cb(err: Any, msg: Any) -> None:
            if err is not None:
                logger.error("Kafka delivery failed: %s", err)
            else:
                logger.debug(
                    "Delivered event",
                    extra={
                        "topic": msg.topic(),
                        "partition": msg.partition(),
                        "offset": msg.offset(),
                        "event_id": event.get("event_id"),
                        "schema_version": schema_version,
                    },
                )

        self._producer.produce(
            topic=self.kafka_config.events_topic,
            key=key,
            value=raw_bytes,
            on_delivery=_delivery_cb,
        )
        self._producer.poll(0)

    def run(
        self,
        count: int = 0,
        interval_seconds: float = 0.5,
        schema_mode: str = "evolve",
        include_invalid_every: int = 0,
    ) -> int:
        """
        Continuously publish sensor events.

        Args:
            count: Total events to publish (0 means run until stopped).
            interval_seconds: Delay between events.
            schema_mode: '1', '2', '3', or 'evolve' (transitions v1 -> v2 -> v3).
            include_invalid_every: If > 0, emit an invalid event every N messages.
        """
        self.load_schema_ids()

        def _handle_signal(signum: int, _frame: Any) -> None:
            logger.info("Producer received signal %s; shutting down", signum)
            self.stop()

        try:
            signal.signal(signal.SIGINT, _handle_signal)
            signal.signal(signal.SIGTERM, _handle_signal)
        except ValueError:
            pass

        sent = 0
        try:
            while self._running and (count == 0 or sent < count):
                sent += 1
                if include_invalid_every > 0 and sent % include_invalid_every == 0:
                    bad_event = self.generate_incompatible_event()
                    self.publish_event(bad_event, schema_version=1)
                    logger.warning("Published intentional invalid event", extra={"event_id": bad_event["event_id"]})
                else:
                    version = self._pick_version(schema_mode, sent, count)
                    event = self.generate_event(schema_version=version)
                    self.publish_event(event, schema_version=version)
                    logger.info(
                        "Published sensor event",
                        extra={
                            "event_id": event["event_id"],
                            "device_id": event["device_id"],
                            "schema_version": version,
                            "seq": sent,
                        },
                    )
                if interval_seconds > 0 and (count == 0 or sent < count):
                    time.sleep(interval_seconds)
        finally:
            self._producer.flush(timeout=10.0)
            logger.info("Producer flushed and stopped", extra={"total_sent": sent})
        return sent

    @staticmethod
    def _pick_version(schema_mode: str, seq: int, total: int) -> int:
        if schema_mode in {"1", "2", "3"}:
            return int(schema_mode)
        # In 'evolve' mode, transition smoothly from v1 -> v2 -> v3
        if total > 0:
            third = max(1, total // 3)
            if seq <= third:
                return 1
            if seq <= 2 * third:
                return 2
            return 3
        # Continuous mode: cycle every 20 events
        phase = ((seq - 1) // 20) % 3
        return phase + 1
