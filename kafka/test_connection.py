"""Quick Kafka broker and topic verification utility for host or Docker testing.

Reads required topic names from `config/platform.yaml` / environment variables
(zero hardcoded Kafka topic strings).
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from config.loader import load_platform_config


def main() -> None:
    parser = argparse.ArgumentParser(description="Verify Kafka broker connectivity and required topics.")
    parser.add_argument(
        "--bootstrap",
        default="localhost:9092",
        help="Kafka bootstrap address (default: localhost:9092 for host; use kafka:29092 inside Docker).",
    )
    args = parser.parse_args()

    from kafka import KafkaConsumer

    cfg = load_platform_config()
    required_topics = {cfg.topic_raw, cfg.topic_metrics, cfg.topic_commands, cfg.topic_events}

    print(f"Connecting to Kafka broker at {args.bootstrap}...")
    consumer = KafkaConsumer(
        bootstrap_servers=args.bootstrap,
        request_timeout_ms=8000,
        api_version_auto_timeout_ms=8000,
    )
    try:
        available = set(consumer.topics())
    finally:
        consumer.close()

    print(f"Available topics: {sorted(available)}")
    missing = sorted(required_topics - available)
    if missing:
        print(f"[FAIL] Missing required topics: {missing}", file=sys.stderr)
        sys.exit(1)

    print(f"[OK] Kafka is reachable at {args.bootstrap} and all 4 required topics exist.")


if __name__ == "__main__":
    main()
