"""Centralized configuration for the Real-Time IoT Ingestion Pipeline."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

BASE_DIR = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class KafkaConfig:
    """Kafka broker, topic, and consumer configuration."""

    bootstrap_servers: str = field(
        default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    )
    events_topic: str = field(
        default_factory=lambda: os.getenv("KAFKA_EVENTS_TOPIC", "iot-sensor-events")
    )
    dlq_topic: str = field(
        default_factory=lambda: os.getenv("KAFKA_DLQ_TOPIC", "iot-sensor-events-dlq")
    )
    consumer_group_id: str = field(
        default_factory=lambda: os.getenv("KAFKA_CONSUMER_GROUP", "iot-sensor-consumer-group")
    )
    auto_offset_reset: str = field(
        default_factory=lambda: os.getenv("KAFKA_AUTO_OFFSET_RESET", "earliest")
    )
    poll_timeout_seconds: float = field(
        default_factory=lambda: float(os.getenv("KAFKA_POLL_TIMEOUT_SECONDS", "1.0"))
    )


@dataclass(frozen=True)
class SchemaRegistryConfig:
    """Confluent Schema Registry configuration."""

    url: str = field(
        default_factory=lambda: os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
    )
    subject: str = field(
        default_factory=lambda: os.getenv("SCHEMA_REGISTRY_SUBJECT", "iot-sensor-events-value")
    )
    compatibility_mode: str = field(
        default_factory=lambda: os.getenv("SCHEMA_COMPATIBILITY_MODE", "BACKWARD")
    )
    schemas_dir: Path = field(
        default_factory=lambda: Path(os.getenv("SCHEMAS_DIR", str(BASE_DIR / "schemas")))
    )
    cache_ttl_seconds: float = field(
        default_factory=lambda: float(os.getenv("SCHEMA_CACHE_TTL_SECONDS", "60.0"))
    )


@dataclass(frozen=True)
class PostgresConfig:
    """PostgreSQL warehouse connection and retry configuration."""

    host: str = field(default_factory=lambda: os.getenv("POSTGRES_HOST", "localhost"))
    port: int = field(default_factory=lambda: int(os.getenv("POSTGRES_PORT", "5432")))
    database: str = field(default_factory=lambda: os.getenv("POSTGRES_DB", "iot_warehouse"))
    user: str = field(default_factory=lambda: os.getenv("POSTGRES_USER", "iot_user"))
    password: str = field(default_factory=lambda: os.getenv("POSTGRES_PASSWORD", "iot_password"))
    max_retries: int = field(default_factory=lambda: int(os.getenv("DB_MAX_RETRIES", "3")))
    retry_backoff_seconds: float = field(
        default_factory=lambda: float(os.getenv("DB_RETRY_BACKOFF_SECONDS", "1.0"))
    )

    @property
    def dsn(self) -> str:
        """Return PostgreSQL connection DSN string."""
        return (
            f"host={self.host} port={self.port} dbname={self.database} "
            f"user={self.user} password={self.password}"
        )


@dataclass(frozen=True)
class BatchConfig:
    """Micro-batching configuration."""

    batch_size: int = field(default_factory=lambda: int(os.getenv("BATCH_SIZE", "100")))
    max_wait_seconds: float = field(
        default_factory=lambda: float(os.getenv("BATCH_MAX_WAIT_SECONDS", "5.0"))
    )


@dataclass(frozen=True)
class DataQualityConfig:
    """Thresholds and rules for sensor data quality validation."""

    min_temperature: float = field(
        default_factory=lambda: float(os.getenv("DQ_MIN_TEMPERATURE", "-50.0"))
    )
    max_temperature: float = field(
        default_factory=lambda: float(os.getenv("DQ_MAX_TEMPERATURE", "100.0"))
    )
    min_humidity: float = field(
        default_factory=lambda: float(os.getenv("DQ_MIN_HUMIDITY", "0.0"))
    )
    max_humidity: float = field(
        default_factory=lambda: float(os.getenv("DQ_MAX_HUMIDITY", "100.0"))
    )
    min_battery: float = field(
        default_factory=lambda: float(os.getenv("DQ_MIN_BATTERY", "0.0"))
    )
    max_battery: float = field(
        default_factory=lambda: float(os.getenv("DQ_MAX_BATTERY", "100.0"))
    )
    min_pressure: float = field(
        default_factory=lambda: float(os.getenv("DQ_MIN_PRESSURE", "300.0"))
    )
    max_pressure: float = field(
        default_factory=lambda: float(os.getenv("DQ_MAX_PRESSURE", "1100.0"))
    )
    device_id_pattern: str = field(
        default_factory=lambda: os.getenv("DQ_DEVICE_ID_PATTERN", r"^[a-zA-Z0-9_-]{3,64}$")
    )
    dedup_cache_size: int = field(
        default_factory=lambda: int(os.getenv("DQ_DEDUP_CACHE_SIZE", "10000"))
    )


@dataclass(frozen=True)
class MonitoringConfig:
    """Logging and Prometheus metrics endpoint configuration."""

    log_level: str = field(default_factory=lambda: os.getenv("LOG_LEVEL", "INFO"))
    metrics_port: int = field(default_factory=lambda: int(os.getenv("METRICS_PORT", "8000")))
    enable_metrics_server: bool = field(
        default_factory=lambda: os.getenv("ENABLE_METRICS_SERVER", "true").lower() == "true"
    )


@dataclass(frozen=True)
class PipelineConfig:
    """Top-level configuration aggregating all pipeline subsystems."""

    kafka: KafkaConfig = field(default_factory=KafkaConfig)
    schema_registry: SchemaRegistryConfig = field(default_factory=SchemaRegistryConfig)
    postgres: PostgresConfig = field(default_factory=PostgresConfig)
    batch: BatchConfig = field(default_factory=BatchConfig)
    data_quality: DataQualityConfig = field(default_factory=DataQualityConfig)
    monitoring: MonitoringConfig = field(default_factory=MonitoringConfig)
