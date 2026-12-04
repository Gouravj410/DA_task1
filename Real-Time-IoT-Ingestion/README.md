# Real-Time IoT Ingestion Pipeline with Schema Drift Handling

A production-style, modular real-time IoT sensor data ingestion pipeline built with **Python 3.12**, **Apache Kafka**, **Confluent Schema Registry (JSON Schema)**, **PostgreSQL**, **Prometheus**, and **Docker Compose**.

The pipeline continuously consumes JSON sensor events, validates them against versioned schemas in Confluent Schema Registry, detects compatible and incompatible schema drift, normalizes and enriches records, enforces business-rule data quality checks, persists valid micro-batches idempotently into PostgreSQL, and routes rejected events to a Dead Letter Topic (`iot-sensor-events-dlq`) without dropping data or stopping the consumer on compatible schema updates.

---

## Architecture

```text
IoT Sensor Producer (producer/iot_producer.py)
        |
        v
Apache Kafka (topic: iot-sensor-events)
        |
        v
Confluent Schema Registry (JSON Schema, BACKWARD compatibility)
        |
        v
Python Streaming Consumer (consumer/kafka_consumer.py)
        |
        v
Schema Validation (src/schema_validator.py)
        |
        v
Schema Drift Detection (src/drift_detector.py)
        |
        v
Data Normalization & Enrichment (src/transformer.py)
        |
        v
Data Quality Validation (src/data_quality.py)
        |
        +-----------------------------------+
        |                                   |
        v                                   v
PostgreSQL Warehouse                Dead Letter Topic
(iot_sensor_readings,               (iot-sensor-events-dlq)
 pipeline_events)
        |
        v
Monitoring & Metrics (Prometheus :8000 + Structured JSON Logs)
```

---

## Technology Stack

- **Streaming**: Apache Kafka (KRaft mode), Confluent Schema Registry (`confluent-kafka`)
- **Programming & Validation**: Python 3.11+, JSON Schema (`jsonschema` Draft-07), Pydantic, Pandas, NumPy
- **Database**: PostgreSQL 16 (`psycopg2-binary`)
- **Monitoring**: Structured JSON Python logging, Prometheus client (`prometheus_client`)
- **Infrastructure**: Docker & Docker Compose
- **Testing**: Pytest

---

## Schema Evolution Strategy

### Compatibility Mode: `BACKWARD`

The Schema Registry subject `iot-sensor-events-value` is configured with `BACKWARD` compatibility.

**Why `BACKWARD`?**
In a streaming pipeline, consumers are upgraded or must continue reading historical and newly evolved events seamlessly. `BACKWARD` compatibility guarantees that a newer schema version (e.g., v2 or v3) can read data produced with an older schema version (e.g., v1). Adding optional fields is accepted; removing required fields or changing field types incompatibly is rejected by Schema Registry.

### Schema Versions

#### Version 1 (`schemas/sensor_v1.json`) — Initial Schema
Required fields: `event_id`, `device_id`, `timestamp`, `temperature`, `humidity`.

```json
{
  "event_id": "evt_1a2b3c4d5e6f",
  "device_id": "sensor_101",
  "timestamp": "2026-12-04T10:30:00Z",
  "temperature": 28.5,
  "humidity": 65.2
}
```

#### Version 2 (`schemas/sensor_v2.json`) — Backward-Compatible Evolution
Adds optional fields `pressure` and `battery_level` (nullable, default `null`). Older v1 messages continue processing with `NULL` values for these columns.

```json
{
  "event_id": "evt_2b3c4d5e6f7a",
  "device_id": "sensor_102",
  "timestamp": "2026-12-04T10:31:00Z",
  "temperature": 24.1,
  "humidity": 58.0,
  "pressure": 1012.4,
  "battery_level": 87.0
}
```

#### Version 3 (`schemas/sensor_v3.json`) — Additional Compatible Fields
Adds optional fields `firmware_version`, `signal_strength`, and `location` (JSON object).

```json
{
  "event_id": "evt_3c4d5e6f7a8b",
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
    "zone": "turbine-1"
  }
}
```

### Schema Compatibility Rules

1. **Optional fields added** -> Accepted (`BACKWARD` compatible).
2. **Existing required fields removed** -> Rejected by Schema Registry compatibility check.
3. **Incompatible field-type changes** (e.g., `temperature` as `"not-a-number"`) -> Rejected by `SchemaValidator` and routed to `iot-sensor-events-dlq`.
4. **Missing optional fields** -> Handled safely as `NULL` in PostgreSQL without crashing the consumer.
5. **Unknown/extra metadata** -> Preserved in `extra_metadata` (`JSONB`) when valid; invalid/unparseable payloads are logged and routed to `iot-sensor-events-dlq`.

---

## Data Transformation & Data Quality

### Normalization & Enrichment (`src/transformer.py`)
- Trims and lowercases `device_id`.
- Normalizes `timestamp` to UTC `TIMESTAMPTZ` (`event_timestamp`).
- Casts numeric fields (`temperature`, `humidity`, `pressure`, `battery_level`, `signal_strength`) to `DOUBLE PRECISION` (`float`), rejecting booleans/NaN/Inf.
- Preserves `location` and any unknown extra fields as `JSONB`.
- Enriches every record with `ingestion_timestamp` (pipeline receipt time in UTC), `schema_version`, `source_topic`, and `processing_status`.

### Data Quality Rules (`src/data_quality.py`)
Separated from JSON Schema validation:
- Missing/empty required fields (`event_id`, `device_id`, `timestamp`, `temperature`, `humidity`).
- Invalid ISO 8601 timestamps.
- Invalid data types.
- Out-of-range values:
  - `temperature`: `[-50.0, 100.0]`
  - `humidity`: `[0.0, 100.0]`
  - `battery_level`: `[0.0, 100.0]`
  - `pressure`: `[300.0, 1100.0]`
- Invalid `device_id` format (`^[a-zA-Z0-9_-]{3,64}$`).
- Duplicate `event_id` detection (in-memory bounded cache + PostgreSQL `ON CONFLICT (event_id) DO NOTHING`).

---

## PostgreSQL Warehouse (`database/init.sql`)

- **`iot_sensor_readings`**: Analytics-ready table with `event_id` as `PRIMARY KEY` for idempotent micro-batch UPSERTs, indexed on `(device_id, event_timestamp DESC)`, `(event_timestamp DESC)`, and `(schema_version)`.
- **`pipeline_events`**: Audit log recording `SCHEMA_DRIFT_DETECTED`, `SCHEMA_VALIDATION_FAILED`, `DATA_QUALITY_FAILED`, and `TRANSFORMATION_FAILED` events.

---

## Monitoring & Alerting (`src/monitoring.py`)

- **Structured JSON Logging**: Every log line is emitted as JSON with `timestamp`, `level`, `logger`, `message`, and structured context fields.
  - Compatible schema updates emit `WARNING` logs (`Compatible schema evolution detected: v1 -> v2`).
  - Incompatible schema changes or validation failures emit `ERROR` logs.
- **Prometheus Metrics** (exposed on `http://localhost:8000/metrics`):
  - Pipeline: `iot_messages_consumed_total`, `iot_messages_processed_total`, `iot_messages_rejected_total`, `iot_messages_duplicate_total`, `iot_processing_errors_total`, `iot_processing_duration_seconds`, `iot_current_batch_size`
  - Schema: `iot_current_schema_version`, `iot_schema_version_changes_total`, `iot_schema_compatibility_failures_total`, `iot_unknown_schema_events_total`
  - Data Quality: `iot_dq_failures_total{category="..."}`

---

## Installation & Running with Docker Compose

### 1. Start Infrastructure & Pipeline Services

```bash
cp .env.example .env
docker compose up -d --build
```

This starts Kafka, creates topics (`iot-sensor-events`, `iot-sensor-events-dlq`), starts Schema Registry, registers `v1`, `v2`, and `v3` schemas with `BACKWARD` compatibility, initializes PostgreSQL, starts the streaming consumer, and starts the simulated producer.

### 2. Run Individual Commands Manually

```bash
# Start only infrastructure
docker compose up -d kafka kafka-init schema-registry postgres

# Register schemas
python scripts/register_schemas.py --compatibility BACKWARD

# Start streaming consumer
python scripts/run_consumer.py

# Start producer (evolve v1 -> v2 -> v3 with periodic invalid events)
python scripts/start_producer.py --count 60 --interval 0.2 --schema-mode evolve --include-invalid-every 15
```

### 3. Inspect Kafka Topics & DLQ

```bash
# List topics
docker exec -it iot-kafka kafka-topics --bootstrap-server localhost:9092 --list

# Inspect Dead Letter Topic messages
docker exec -it iot-kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic iot-sensor-events-dlq --from-beginning --max-messages 5
```

### 4. Query PostgreSQL Warehouse

```bash
docker exec -it iot-postgres psql -U iot_user -d iot_warehouse -c "SELECT schema_version, COUNT(*) FROM iot_sensor_readings GROUP BY schema_version ORDER BY schema_version;"
docker exec -it iot-postgres psql -U iot_user -d iot_warehouse -c "SELECT event_id, device_id, temperature, humidity, pressure, battery_level, firmware_version, schema_version FROM iot_sensor_readings ORDER BY ingestion_timestamp DESC LIMIT 10;"
docker exec -it iot-postgres psql -U iot_user -d iot_warehouse -c "SELECT event_type, processing_status, COUNT(*) FROM pipeline_events GROUP BY event_type, processing_status;"
```

### 5. Demonstrating Compatible vs. Incompatible Schema Updates

- **Compatible Update**: Run the producer with `--schema-mode evolve`. As events transition from `v1` -> `v2` -> `v3`, the running consumer logs `WARNING` drift notices, updates `iot_current_schema_version`, and continues persisting records without downtime.
- **Incompatible Update**: Testing compatibility of a schema that removes a required field (e.g., `temperature`) or changes its type to `string` against `BACKWARD` mode returns `is_compatible: false` from Schema Registry, and publishing a payload with `"temperature": "bad"` is rejected by `SchemaValidator`, logged at `ERROR` level, and routed to `iot-sensor-events-dlq`.

### 6. Stop Environment

```bash
docker compose down -v
```

---

## Testing

Run the full automated Pytest suite:

```bash
pytest -v
```

Test coverage includes:
- `tests/test_schema_evolution.py`: v1/v2/v3 validation, wire-format decoding, missing optional fields, compatible vs. incompatible schema checks, and drift detection.
- `tests/test_transformer.py`: Field normalization, UTC timestamp conversion, type casting, default/null handling, unknown metadata preservation, and invalid data errors.
- `tests/test_data_quality.py`: Missing required fields, out-of-range sensor values, invalid timestamps, invalid device IDs, and duplicate event IDs.
- `tests/test_pipeline.py`: Micro-batch flushing (size & timeout), PostgreSQL retry/failure handling, DLQ routing, idempotent duplicate handling, and manual Kafka offset commit ordering.

---

## Troubleshooting

- **Schema Registry not ready**: Wait for `docker compose ps` to show `iot-schema-registry` as `healthy` before running `scripts/register_schemas.py`.
- **Consumer not receiving messages**: Check `KAFKA_AUTO_OFFSET_RESET=earliest` and verify `iot-sensor-events` exists via `kafka-topics --list`.
- **PostgreSQL connection refused**: Ensure `postgres` container is healthy and credentials in `.env` match `docker-compose.yml`.
