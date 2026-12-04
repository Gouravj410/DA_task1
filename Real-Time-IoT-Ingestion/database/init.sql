-- PostgreSQL Warehouse Initialization Script
-- Creates analytics-ready tables and indexes for IoT sensor ingestion

CREATE TABLE IF NOT EXISTS iot_sensor_readings (
    event_id            VARCHAR(128) PRIMARY KEY,
    device_id           VARCHAR(64)  NOT NULL,
    event_timestamp     TIMESTAMPTZ  NOT NULL,
    temperature         DOUBLE PRECISION NOT NULL,
    humidity            DOUBLE PRECISION NOT NULL,
    pressure            DOUBLE PRECISION,
    battery_level       DOUBLE PRECISION,
    firmware_version    VARCHAR(64),
    signal_strength     DOUBLE PRECISION,
    location            JSONB,
    extra_metadata      JSONB,
    schema_version      INTEGER      NOT NULL,
    ingestion_timestamp TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    source_topic        VARCHAR(128) NOT NULL,
    processing_status   VARCHAR(32)  NOT NULL DEFAULT 'PROCESSED'
);

CREATE INDEX IF NOT EXISTS idx_iot_readings_device_ts
    ON iot_sensor_readings (device_id, event_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_iot_readings_event_ts
    ON iot_sensor_readings (event_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_iot_readings_schema_ver
    ON iot_sensor_readings (schema_version);

CREATE TABLE IF NOT EXISTS pipeline_events (
    id                  BIGSERIAL PRIMARY KEY,
    event_id            VARCHAR(128),
    event_type          VARCHAR(64)  NOT NULL,
    schema_version      INTEGER,
    event_timestamp     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    error_message       TEXT,
    processing_status   VARCHAR(32)  NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_pipeline_events_event_id
    ON pipeline_events (event_id);

CREATE INDEX IF NOT EXISTS idx_pipeline_events_type_ts
    ON pipeline_events (event_type, event_timestamp DESC);
