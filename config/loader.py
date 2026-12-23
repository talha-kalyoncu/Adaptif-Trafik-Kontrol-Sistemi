"""Modular configuration loader for the Grup 41 Member 2 data platform.

Reads runtime environment variables and `config/platform.yaml` so zero Kafka
topic names, intersection IDs, or database table names are hardcoded in services.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Mapping, Optional

import yaml


def _resolve_config_path(raw_path: str) -> Path:
    candidate = Path(raw_path)
    if candidate.exists():
        return candidate
    repo_root = Path(__file__).resolve().parent.parent
    fallback = repo_root / "config" / "platform.yaml"
    if fallback.exists():
        return fallback
    return candidate


@dataclass(frozen=True)
class PlatformConfig:
    kafka_bootstrap_servers: str
    topic_raw: str
    topic_metrics: str
    topic_commands: str
    topic_events: str
    consumer_group_writer: str
    clickhouse_host: str
    clickhouse_http_port: int
    clickhouse_db: str
    clickhouse_user: str
    clickhouse_password: str
    clickhouse_tables: Dict[str, str]
    intersections: List[str]
    directions: List[str]
    window_duration_sec: int
    watermark_sec: int
    trigger_interval_sec: int
    expected_step_sec: float
    expected_sim_duration_sec: int
    expected_lanes: int
    run_id: str
    scenario: str
    mode: str
    seed: int
    sample_step_delay_sec: float
    sample_sim_duration_sec: int

    @property
    def clickhouse_url(self) -> str:
        return f"http://{self.clickhouse_host}:{self.clickhouse_http_port}"

    def table_name(self, logical_key: str) -> str:
        return self.clickhouse_tables[logical_key]


def load_platform_config(
    env: Optional[Mapping[str, str]] = None,
    yaml_path: Optional[Path] = None,
) -> PlatformConfig:
    source = os.environ if env is None else env
    cfg_path = yaml_path or _resolve_config_path(
        source.get("PLATFORM_CONFIG_PATH", "config/platform.yaml")
    )

    raw_yaml: dict = {}
    if cfg_path.exists():
        with open(cfg_path, "r", encoding="utf-8") as fh:
            raw_yaml = yaml.safe_load(fh) or {}

    kafka_cfg = raw_yaml.get("kafka", {})
    topics_cfg = kafka_cfg.get("topics", {})
    net_cfg = raw_yaml.get("network", {})
    stream_cfg = raw_yaml.get("streaming", {})
    ch_cfg = raw_yaml.get("clickhouse", {})
    tables_cfg = ch_cfg.get("tables", {})

    scenario = source.get("SCENARIO", "S2").strip().upper()
    mode = source.get("MODE", "adaptive").strip().lower()
    if mode not in {"fixed", "adaptive"}:
        raise ValueError(f"MODE must be 'fixed' or 'adaptive', got: {mode!r}")

    seed = int(source.get("SEED", "11"))
    raw_run_id = source.get("RUN_ID", "").strip()
    run_id = raw_run_id or f"{scenario}_{mode}_seed{seed}"

    intersections = [str(i) for i in net_cfg.get("intersections", [])]
    if len(intersections) < 3:
        raise ValueError(
            f"Platform config must declare at least 3 intersections, found {len(intersections)}"
        )

    return PlatformConfig(
        kafka_bootstrap_servers=source.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        topic_raw=source.get("TOPIC_RAW", str(topics_cfg["raw"])),
        topic_metrics=source.get("TOPIC_METRICS", str(topics_cfg["metrics"])),
        topic_commands=source.get("TOPIC_COMMANDS", str(topics_cfg["commands"])),
        topic_events=source.get("TOPIC_EVENTS", str(topics_cfg["events"])),
        consumer_group_writer=source.get(
            "KAFKA_CONSUMER_GROUP_WRITER", "clickhouse-writer-group"
        ),
        clickhouse_host=source.get("CLICKHOUSE_HOST", "localhost"),
        clickhouse_http_port=int(source.get("CLICKHOUSE_HTTP_PORT", "8123")),
        clickhouse_db=source.get("CLICKHOUSE_DB", str(ch_cfg.get("database", "traffic_db"))),
        clickhouse_user=source.get("CLICKHOUSE_USER", "default"),
        clickhouse_password=source.get("CLICKHOUSE_PASSWORD", "traffic_pass"),
        clickhouse_tables={str(k): str(v) for k, v in tables_cfg.items()},
        intersections=intersections,
        directions=[str(d) for d in net_cfg.get("directions", ["main", "side"])],
        window_duration_sec=int(
            source.get("WINDOW_DURATION_SEC", str(stream_cfg.get("window_duration_sec", 10)))
        ),
        watermark_sec=int(stream_cfg.get("watermark_sec", 2)),
        trigger_interval_sec=int(stream_cfg.get("trigger_interval_sec", 2)),
        expected_step_sec=float(stream_cfg.get("expected_step_sec", 1.0)),
        expected_sim_duration_sec=int(stream_cfg.get("expected_sim_duration_sec", 2400)),
        expected_lanes=int(stream_cfg.get("expected_lanes", 29)),
        run_id=run_id,
        scenario=scenario,
        mode=mode,
        seed=seed,
        sample_step_delay_sec=float(source.get("SAMPLE_STEP_DELAY_SEC", "0.5")),
        sample_sim_duration_sec=int(source.get("SAMPLE_SIM_DURATION_SEC", "600")),
    )
