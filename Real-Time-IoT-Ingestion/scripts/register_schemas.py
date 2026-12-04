"""CLI script to register JSON schemas in Confluent Schema Registry."""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.config import SchemaRegistryConfig
from src.monitoring import configure_logging
from src.schema_manager import SchemaManager

logger = logging.getLogger(__name__)


def main() -> int:
    parser = argparse.ArgumentParser(description="Register IoT JSON schemas in Confluent Schema Registry.")
    parser.add_argument("--compatibility", default="BACKWARD", help="Compatibility mode (default: BACKWARD)")
    args = parser.parse_args()

    configure_logging("INFO")
    cfg = SchemaRegistryConfig(compatibility_mode=args.compatibility)
    manager = SchemaManager(cfg)

    if not manager.is_available():
        logger.error("Schema Registry is not reachable at %s", cfg.url)
        return 1

    registered = manager.register_local_schemas()
    for reg in registered:
        print(f"Registered {reg.subject} v{reg.version} (schema_id={reg.schema_id})")
    print(f"Compatibility mode set to: {manager.get_compatibility()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
