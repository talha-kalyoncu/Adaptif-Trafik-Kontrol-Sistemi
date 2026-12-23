"""Kafka -> ClickHouse ingestion service with decision_id end-to-end latency correlation.

Subscribes to the platform's metrics, commands, and applied-events Kafka topics,
matches `decision_id` between commands and applied events when needed, computes
real UTC end-to-end latency (`applied_ts_ms - source_ts_ms`), and persists clean
JSONEachRow batches to ClickHouse.
"""

from __future__ import annotations

import json
import logging
import sys
import time
from collections import OrderedDict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from config.loader import PlatformConfig, load_platform_config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [clickhouse-writer] %(levelname)s %(message)s",
)
logger = logging.getLogger("clickhouse-writer")


def _utc_now_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


class ClickHouseWriterProcessor:
    """Pure message router & latency correlator (easy to unit test without Kafka)."""

    def __init__(
        self,
        topic_metrics: str,
        topic_commands: str,
        topic_events: str,
        table_metrics: str,
        table_commands: str,
        table_events: str,
        max_cache_size: int = 10_000,
    ) -> None:
        self.topic_metrics = topic_metrics
        self.topic_commands = topic_commands
        self.topic_events = topic_events
        self.table_metrics = table_metrics
        self.table_commands = table_commands
        self.table_events = table_events
        self._max_cache_size = max_cache_size
        # Bounded LRU cache: decision_id -> (source_ts_ms, decided_ts_ms)
        self._command_ts_cache: OrderedDict[str, Tuple[int, int]] = OrderedDict()
        self.malformed_count = 0

    def _cache_command(self, decision_id: str, source_ts_ms: int, decided_ts_ms: int) -> None:
        if not decision_id:
            return
        self._command_ts_cache[decision_id] = (source_ts_ms, decided_ts_ms)
        self._command_ts_cache.move_to_end(decision_id)
        while len(self._command_ts_cache) > self._max_cache_size:
            self._command_ts_cache.popitem(last=False)

    def _lookup_command(self, decision_id: str) -> Tuple[int, int]:
        if decision_id in self._command_ts_cache:
            self._command_ts_cache.move_to_end(decision_id)
            return self._command_ts_cache[decision_id]
        return (0, 0)

    def process_message(self, topic: str, raw_payload: str | bytes | dict) -> Optional[Tuple[str, Dict[str, Any]]]:
        """Parse and transform a Kafka message into `(table_name, row_dict)`."""
        try:
            if isinstance(raw_payload, (bytes, bytearray)):
                data = json.loads(raw_payload.decode("utf-8"))
            elif isinstance(raw_payload, str):
                data = json.loads(raw_payload)
            elif isinstance(raw_payload, dict):
                data = raw_payload
            else:
                raise ValueError("Unsupported payload type")
            if not isinstance(data, dict):
                raise ValueError("Payload must be a JSON object")
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
            self.malformed_count += 1
            return None

        ts = _utc_now_str()
        try:
            if topic == self.topic_metrics:
                row = {
                    "ts": ts,
                    "run_id": str(data["run_id"]),
                    "scenario": str(data["scenario"]),
                    "mode": str(data["mode"]),
                    "seed": int(data["seed"]),
                    "intersection_id": str(data["intersection_id"]),
                    "direction": str(data.get("direction", "main")),
                    "window_start_sec": float(data["window_start_sec"]),
                    "window_end_sec": float(data["window_end_sec"]),
                    "source_ts_ms": int(data.get("source_ts_ms", 0)),
                    "spark_ts_ms": int(data.get("spark_ts_ms", 0)),
                    "queue_length": float(data.get("queue_length", 0.0)),
                    "avg_waiting_time_sec": float(data.get("avg_waiting_time_sec", 0.0)),
                    "avg_speed_mps": float(data.get("avg_speed_mps", 0.0)),
                    "occupancy_pct": float(data.get("occupancy_pct", 0.0)),
                    "vehicle_count_avg": float(data.get("vehicle_count_avg", 0.0)),
                    "throughput_count": int(data.get("throughput_count", 0)),
                    "records_in_window": int(data.get("records_in_window", 0)),
                    "active_plan": str(data.get("active_plan") or "PLAN_BALANCED"),
                }
                return self.table_metrics, row

            if topic == self.topic_commands:
                run_id = str(data.get("run_id") or data["deney_id"])
                window_end = float(data.get("window_end_sec", data.get("pencere_bitis", 0.0)))
                decision_id = str(data.get("decision_id") or f"{run_id}_w{int(window_end)}")
                source_ts_ms = int(data.get("source_ts_ms", 0))
                decided_ts_ms = int(data.get("decided_ts_ms", int(time.time() * 1000)))
                self._cache_command(decision_id, source_ts_ms, decided_ts_ms)
                self._cache_command(f"{run_id}_w{int(window_end)}", source_ts_ms, decided_ts_ms)

                scenario = str(data.get("scenario") or run_id.split("-")[0] or "S1")
                mode_raw = str(data.get("mode") or data.get("algoritma") or "adaptive").lower()
                mode = "fixed" if mode_raw in {"sabit", "sabit_koordineli", "fixed"} else ("adaptive" if mode_raw in {"adaptif", "adaptif_koordineli", "adaptive"} else mode_raw)
                seed = int(data.get("seed", 42))
                if "intersection_id" in data:
                    intersection_id = str(data["intersection_id"])
                    selected_plan = str(data.get("selected_plan", ""))
                    reason = str(data.get("reason", ""))
                else:
                    faz_sureleri = data.get("faz_sureleri", {})
                    intersection_id = "CORRIDOR"
                    selected_plan = "COORDINATED_PLAN"
                    reason = json.dumps(faz_sureleri, ensure_ascii=False)

                row = {
                    "ts": ts,
                    "decision_id": decision_id,
                    "run_id": run_id,
                    "scenario": scenario,
                    "mode": mode,
                    "seed": seed,
                    "intersection_id": intersection_id,
                    "window_end_sec": window_end,
                    "congestion_level": str(data.get("congestion_level", "COORDINATED" if "faz_sureleri" in data else "UNKNOWN")),
                    "previous_plan": str(data.get("previous_plan", "")),
                    "selected_plan": selected_plan,
                    "reason": reason,
                    "source_ts_ms": source_ts_ms,
                    "decided_ts_ms": decided_ts_ms,
                }
                return self.table_commands, row

            if topic == self.topic_events:
                run_id = str(data.get("run_id") or data["deney_id"])
                window_ref = int(float(data.get("pencere_bitis", data.get("window_end_sec", 0))))
                fallback_key = f"{run_id}_w{window_ref}"
                decision_id = str(data.get("decision_id") or fallback_key)

                cached_src, cached_dec = self._lookup_command(decision_id)
                if cached_src == 0 and decision_id != fallback_key:
                    cached_src, cached_dec = self._lookup_command(fallback_key)

                source_ts_ms = int(data.get("source_ts_ms") or cached_src or 0)
                decided_ts_ms = int(data.get("decided_ts_ms") or cached_dec or 0)
                applied_ts_ms = int(data.get("applied_ts_ms", int(time.time() * 1000)))
                e2e_ms = float(max(0, applied_ts_ms - source_ts_ms)) if source_ts_ms > 0 else 0.0

                scenario = str(data.get("scenario") or run_id.split("-")[0] or "S1")
                mode_raw = str(data.get("mode") or data.get("algoritma") or "adaptive").lower()
                mode = "fixed" if mode_raw in {"sabit", "sabit_koordineli", "fixed"} else ("adaptive" if mode_raw in {"adaptif", "adaptif_koordineli", "adaptive"} else mode_raw)
                seed = int(data.get("seed", 42))
                intersection_id = str(data.get("intersection_id") or data["kavsak_id"])
                sim_time_sec = float(data.get("sim_time_sec", data.get("simulasyon_zamani", 0.0)))
                if "applied_plan" in data:
                    applied_plan = str(data["applied_plan"])
                else:
                    faz = data.get("faz", "")
                    sure = data.get("sure", "")
                    applied_plan = f"PHASE_{faz}_{sure}s"

                row = {
                    "ts": ts,
                    "decision_id": decision_id,
                    "run_id": run_id,
                    "scenario": scenario,
                    "mode": mode,
                    "seed": seed,
                    "intersection_id": intersection_id,
                    "sim_time_sec": sim_time_sec,
                    "previous_plan": str(data.get("previous_plan", "")),
                    "applied_plan": applied_plan,
                    "safe_phase_applied": 1 if bool(data.get("safe_phase_applied", True)) else 0,
                    "source_ts_ms": source_ts_ms,
                    "decided_ts_ms": decided_ts_ms,
                    "applied_ts_ms": applied_ts_ms,
                    "end_to_end_latency_ms": round(e2e_ms, 2),
                }
                return self.table_events, row
        except (KeyError, TypeError, ValueError):
            self.malformed_count += 1
            return None

        return None


def _flush_batches(cfg: PlatformConfig, buffers: Dict[str, List[Dict[str, Any]]]) -> None:
    for table, rows in list(buffers.items()):
        if not rows:
            continue
        body = ("\n".join(json.dumps(r) for r in rows) + "\n").encode("utf-8")
        try:
            resp = requests.post(
                f"{cfg.clickhouse_url}/",
                params={"query": f"INSERT INTO {cfg.clickhouse_db}.{table} FORMAT JSONEachRow"},
                data=body,
                auth=(cfg.clickhouse_user, cfg.clickhouse_password),
                timeout=8,
            )
            if resp.status_code >= 300:
                logger.warning("Insert to %s failed (%s): %s", table, resp.status_code, resp.text[:250])
            else:
                logger.info("Inserted %d rows -> %s.%s", len(rows), cfg.clickhouse_db, table)
                rows.clear()
        except requests.RequestException as exc:
            logger.warning("ClickHouse unreachable during %s insert: %s", table, exc)


def main() -> None:
    from kafka import KafkaConsumer

    cfg = load_platform_config()
    processor = ClickHouseWriterProcessor(
        topic_metrics=cfg.topic_metrics,
        topic_commands=cfg.topic_commands,
        topic_events=cfg.topic_events,
        table_metrics=cfg.table_name("windowed_metrics"),
        table_commands=cfg.table_name("control_commands"),
        table_events=cfg.table_name("applied_events"),
    )

    topics = [cfg.topic_metrics, cfg.topic_commands, cfg.topic_events]
    logger.info(
        "Starting clickhouse-writer | broker=%s | topics=%s | db=%s",
        cfg.kafka_bootstrap_servers,
        topics,
        cfg.clickhouse_db,
    )

    consumer = KafkaConsumer(
        *topics,
        bootstrap_servers=cfg.kafka_bootstrap_servers,
        group_id=cfg.consumer_group_writer,
        auto_offset_reset="latest",
        enable_auto_commit=True,
    )

    buffers: Dict[str, List[Dict[str, Any]]] = {
        processor.table_metrics: [],
        processor.table_commands: [],
        processor.table_events: [],
    }
    last_flush = time.time()

    try:
        while True:
            records = consumer.poll(timeout_ms=500, max_records=200)
            for tp, msgs in records.items():
                for rec in msgs:
                    res = processor.process_message(tp.topic, rec.value)
                    if res is not None:
                        tbl, row = res
                        buffers[tbl].append(row)

            pending = sum(len(v) for v in buffers.values())
            if pending >= 50 or (pending > 0 and (time.time() - last_flush) >= 1.5):
                _flush_batches(cfg, buffers)
                last_flush = time.time()
    finally:
        _flush_batches(cfg, buffers)
        consumer.close()


if __name__ == "__main__":
    main()
