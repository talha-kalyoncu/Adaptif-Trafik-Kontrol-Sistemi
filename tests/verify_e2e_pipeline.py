"""Post-launch E2E verification for the Docker Compose data platform.

Verifies ClickHouse health, row counts across all core tables, and non-zero
end-to-end latency correlation when running `--profile mock` or `--profile full`.
"""

from __future__ import annotations

import os
import sys

import requests


def _scalar(url: str, sql: str, auth: tuple[str, str]) -> str:
    resp = requests.get(url, params={"query": sql}, auth=auth, timeout=10)
    resp.raise_for_status()
    return resp.text.strip()


def main() -> None:
    host = os.environ.get("CLICKHOUSE_HOST", "localhost")
    port = os.environ.get("CLICKHOUSE_HTTP_PORT", "8123")
    db = os.environ.get("CLICKHOUSE_DB", "traffic_db")
    auth = (
        os.environ.get("CLICKHOUSE_USER", "default"),
        os.environ.get("CLICKHOUSE_PASSWORD", "traffic_pass"),
    )
    url = f"http://{host}:{port}/"

    ping = requests.get(f"{url}ping", timeout=5)
    assert ping.status_code == 200 and "Ok" in ping.text, f"ClickHouse ping failed: {ping.text}"
    print("[OK] ClickHouse is healthy.")

    tables = [
        "windowed_metrics",
        "control_commands",
        "applied_events",
        "stream_health",
        "experiment_summary",
    ]
    counts = {}
    for tbl in tables:
        c = int(_scalar(url, f"SELECT count() FROM {db}.{tbl}", auth))
        counts[tbl] = c
        print(f"  {db}.{tbl}: {c} rows")

    for required in ("windowed_metrics", "stream_health"):
        if counts[required] == 0:
            print(f"[FAIL] {db}.{required} is empty.", file=sys.stderr)
            sys.exit(1)

    if counts["applied_events"] > 0:
        avg_lat = float(
            _scalar(
                url,
                f"SELECT round(avg(end_to_end_latency_ms), 2) FROM {db}.applied_events WHERE end_to_end_latency_ms > 0",
                auth,
            )
            or 0.0
        )
        print(f"  Avg end-to-end latency: {avg_lat} ms")
        if avg_lat <= 0:
            print("[FAIL] Expected positive end_to_end_latency_ms in applied_events.", file=sys.stderr)
            sys.exit(1)

    print("[OK] Grup 41 Member 2 data platform E2E check passed.")


if __name__ == "__main__":
    main()
