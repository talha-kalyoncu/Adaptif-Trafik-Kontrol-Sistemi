"""Sample telemetry, command and event producer for standalone data-platform testing.

Lets Member 2 verify Kafka -> Spark -> ClickHouse -> Grafana end-to-end before
SUMO integration, using the exact shared JSON schemas in `contracts/`.
"""

from __future__ import annotations

import argparse
import json
import logging
import random
import sys
import time
import uuid
from pathlib import Path

from kafka import KafkaProducer

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from config.loader import load_platform_config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [sample-producer] %(levelname)s %(message)s",
)
logger = logging.getLogger("sample-producer")


def main() -> None:
    parser = argparse.ArgumentParser(description="Emit contract-valid mock traffic streams to Kafka.")
    parser.add_argument(
        "--include-control-sim",
        action="store_true",
        help="Also emit matching sample command and applied-event messages to test timeline & latency.",
    )
    parser.add_argument(
        "--inject-malformed",
        action="store_true",
        help="Periodically emit malformed JSON to verify Spark error handling.",
    )
    args = parser.parse_args()

    cfg = load_platform_config()
    rng = random.Random(cfg.seed)
    producer = KafkaProducer(
        bootstrap_servers=cfg.kafka_bootstrap_servers,
        value_serializer=lambda v: v if isinstance(v, (bytes, bytearray)) else json.dumps(v).encode("utf-8"),
    )

    active_plan = {iid: "PLAN_BALANCED" for iid in cfg.intersections}
    last_switch = {iid: -100.0 for iid in cfg.intersections}
    seq = 0

    logger.info(
        "Starting sample-producer | run_id=%s | scenario=%s | mode=%s | intersections=%s | raw_topic=%s",
        cfg.run_id,
        cfg.scenario,
        cfg.mode,
        cfg.intersections,
        cfg.topic_raw,
    )

    try:
        for step in range(cfg.sample_sim_duration_sec):
            sim_time = float(step + 1)
            source_ts_ms = int(time.time() * 1000)
            in_disturbance = 120.0 <= sim_time <= 420.0

            for iid in cfg.intersections:
                for direction in cfg.directions:
                    is_congested = (
                        (cfg.scenario == "S2" and direction == "main" and in_disturbance)
                        or (cfg.scenario == "S3" and iid == cfg.intersections[1] and in_disturbance)
                    )
                    if is_congested:
                        veh_cnt = rng.randint(14, 24)
                        halting = rng.randint(9, min(veh_cnt, 18))
                        avg_wait = rng.uniform(22.0, 44.0)
                        avg_speed = rng.uniform(1.1, 3.4)
                        occupancy = rng.uniform(55.0, 84.0)
                    else:
                        veh_cnt = rng.randint(3, 9)
                        halting = rng.randint(0, min(veh_cnt, 4))
                        avg_wait = rng.uniform(2.0, 12.0)
                        avg_speed = rng.uniform(6.8, 12.2)
                        occupancy = rng.uniform(10.0, 32.0)

                    raw_msg = {
                        "run_id": cfg.run_id,
                        "scenario": cfg.scenario,
                        "mode": cfg.mode,
                        "seed": cfg.seed,
                        "intersection_id": iid,
                        "direction": direction,
                        "sim_time_sec": sim_time,
                        "source_ts_ms": source_ts_ms,
                        "vehicle_count": veh_cnt,
                        "halting_count": halting,
                        "total_waiting_time_sec": round(avg_wait * veh_cnt, 2),
                        "avg_speed_mps": round(avg_speed, 2),
                        "occupancy_pct": round(occupancy, 2),
                        "departed_count": rng.randint(0, 3),
                        "active_plan": active_plan[iid],
                    }
                    producer.send(cfg.topic_raw, value=raw_msg)

                # Optional simulated control command + event pair (every >=60s sim time)
                if args.include_control_sim and cfg.mode == "adaptive" and int(sim_time) % cfg.window_duration_sec == 0:
                    target_plan = (
                        "PLAN_MAIN_PRIORITY"
                        if (cfg.scenario == "S2" and in_disturbance)
                        else ("PLAN_HEAVY_CYCLE" if (cfg.scenario == "S3" and in_disturbance and iid == cfg.intersections[1]) else "PLAN_BALANCED")
                    )
                    if target_plan != active_plan[iid] and (sim_time - last_switch[iid]) >= 60.0:
                        seq += 1
                        decision_id = f"mock_dec_{seq:04d}_{uuid.uuid4().hex[:6]}"
                        prev_plan = active_plan[iid]
                        decided_ts_ms = source_ts_ms + rng.randint(180, 420)
                        applied_ts_ms = decided_ts_ms + rng.randint(120, 480)

                        cmd_msg = {
                            "decision_id": decision_id,
                            "run_id": cfg.run_id,
                            "scenario": cfg.scenario,
                            "mode": cfg.mode,
                            "seed": cfg.seed,
                            "intersection_id": iid,
                            "window_end_sec": sim_time,
                            "congestion_level": "HIGH" if target_plan != "PLAN_BALANCED" else "LOW",
                            "previous_plan": prev_plan,
                            "selected_plan": target_plan,
                            "reason": "mock_threshold_trigger" if target_plan != "PLAN_BALANCED" else "mock_recovery_hysteresis",
                            "source_ts_ms": source_ts_ms,
                            "decided_ts_ms": decided_ts_ms,
                        }
                        evt_msg = {
                            "decision_id": decision_id,
                            "run_id": cfg.run_id,
                            "scenario": cfg.scenario,
                            "mode": cfg.mode,
                            "seed": cfg.seed,
                            "intersection_id": iid,
                            "sim_time_sec": sim_time + 1.0,
                            "previous_plan": prev_plan,
                            "applied_plan": target_plan,
                            "safe_phase_applied": True,
                            "source_ts_ms": source_ts_ms,
                            "applied_ts_ms": applied_ts_ms,
                        }
                        producer.send(cfg.topic_commands, value=cmd_msg)
                        producer.send(cfg.topic_events, value=evt_msg)
                        active_plan[iid] = target_plan
                        last_switch[iid] = sim_time
                        logger.info(
                            "Simulated switch %s: %s -> %s (e2e=%dms)",
                            iid,
                            prev_plan,
                            target_plan,
                            applied_ts_ms - source_ts_ms,
                        )

            # Inject an occasional malformed record to verify Spark skips it cleanly
            if args.inject_malformed and step > 0 and step % 45 == 0:
                producer.send(cfg.topic_raw, value=b"{malformed_json_missing_brace")

            producer.flush()
            if step % 30 == 0:
                logger.info("Sample progress: t=%.0fs / %ds", sim_time, cfg.sample_sim_duration_sec)
            if cfg.sample_step_delay_sec > 0:
                time.sleep(cfg.sample_step_delay_sec)
    finally:
        producer.close()
    logger.info("Sample producer finished run_id=%s", cfg.run_id)


if __name__ == "__main__":
    main()
