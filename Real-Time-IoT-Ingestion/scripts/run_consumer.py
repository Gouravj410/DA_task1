"""CLI script to start the IoT Kafka streaming consumer."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from consumer.kafka_consumer import IoTStreamingConsumer
from src.config import PipelineConfig
from src.monitoring import configure_logging


def main() -> int:
    parser = argparse.ArgumentParser(description="Run the IoT Kafka streaming consumer.")
    parser.add_argument("--max-messages", type=int, default=None, help="Optional max messages before exit")
    args = parser.parse_args()

    cfg = PipelineConfig()
    configure_logging(cfg.monitoring.log_level)

    consumer = IoTStreamingConsumer(config=cfg)
    consumer.run(max_messages=args.max_messages)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
