"""CLI script to start the simulated IoT sensor event producer."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from producer.iot_producer import IoTSensorProducer
from src.config import PipelineConfig
from src.monitoring import configure_logging


def main() -> int:
    parser = argparse.ArgumentParser(description="Run the simulated IoT sensor Kafka producer.")
    parser.add_argument("--count", type=int, default=30, help="Number of events to publish (0 = continuous)")
    parser.add_argument("--interval", type=float, default=0.5, help="Interval between events in seconds")
    parser.add_argument(
        "--schema-mode",
        choices=["1", "2", "3", "evolve"],
        default="evolve",
        help="Schema version mode to publish",
    )
    parser.add_argument(
        "--include-invalid-every",
        type=int,
        default=0,
        help="Emit an invalid event every N messages for DLQ testing (0 = disabled)",
    )
    parser.add_argument("--plain-json", action="store_true", help="Publish plain JSON without wire header")
    args = parser.parse_args()

    cfg = PipelineConfig()
    configure_logging(cfg.monitoring.log_level)

    producer = IoTSensorProducer(
        kafka_config=cfg.kafka,
        registry_config=cfg.schema_registry,
        use_wire_format=not args.plain_json,
    )
    sent = producer.run(
        count=args.count,
        interval_seconds=args.interval,
        schema_mode=args.schema_mode,
        include_invalid_every=args.include_invalid_every,
    )
    print(f"Published {sent} events to topic '{cfg.kafka.events_topic}'.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
