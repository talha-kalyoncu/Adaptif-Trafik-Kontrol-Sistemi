"""Pure analytics & malformed-record handling for Spark Structured Streaming.

STRICT LAYER SEPARATION:
- Parses raw JSON telemetry, filters malformed or out-of-range records safely.
- Computes reproducible tumbling-window traffic indicators per intersection/direction.
- Contains ZERO signal control, threshold evaluation, or SUMO/TraCI code.
"""

from __future__ import annotations

import json
import math
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Tuple

REQUIRED_RAW_FIELDS = (
    "run_id",
    "scenario",
    "mode",
    "seed",
    "intersection_id",
    "direction",
    "sim_time_sec",
    "source_ts_ms",
)


def _iso_to_epoch_ms(ts_value: Any) -> Optional[int]:
    if ts_value is None:
        return None
    if isinstance(ts_value, (int, float)):
        return int(ts_value)
    text = str(ts_value).strip()
    if not text:
        return None
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)
    except ValueError:
        return None


def _normalize_occupancy_pct(value: Any) -> float:
    try:
        occ = float(value or 0.0)
    except (TypeError, ValueError):
        return 0.0
    # SUMO traci.lane.getLastStepOccupancy() returns 0..1 fraction in older/raw exports
    if 0.0 < occ <= 1.0:
        occ = occ * 100.0
    return round(occ, 3)


def _normalize_turkish_raw(data: Dict[str, Any]) -> Dict[str, Any]:
    """Map `simulation/trafik_verisi.py` Turkish keys into the canonical contract."""
    arac_sayisi = data.get("arac_sayisi", 0)
    ort_bekleme = data.get("ortalama_bekleme_sn", 0.0)
    try:
        veh_cnt_num = float(arac_sayisi or 0)
        wait_num = float(ort_bekleme or 0.0)
    except (TypeError, ValueError):
        veh_cnt_num, wait_num = 0.0, 0.0

    ort_hiz = data.get("ortalama_hiz_m_s")
    mode_raw = str(data.get("algoritma", "sabit")).strip().lower()
    mode_norm = "fixed" if mode_raw in {"sabit", "sabit_koordineli", "fixed"} else ("adaptive" if mode_raw in {"adaptif", "adaptif_koordineli", "adaptive"} else mode_raw)

    faz = data.get("faz")
    active_plan = str(data.get("active_plan") or (f"PHASE_{faz}" if faz is not None else "PLAN_BALANCED"))

    return {
        "run_id": data.get("deney_id"),
        "scenario": str(data.get("senaryo", "")).upper() or None,
        "mode": mode_norm,
        "seed": data.get("seed", 42),
        "intersection_id": data.get("kavsak_id"),
        "direction": data.get("serit_id") or data.get("yon") or "main",
        "sim_time_sec": data.get("simulasyon_zamani"),
        "source_ts_ms": _iso_to_epoch_ms(data.get("olcum_zamani")),
        "vehicle_count": arac_sayisi,
        "halting_count": data.get("kuyruk_uzunlugu", 0),
        "total_waiting_time_sec": round(wait_num * veh_cnt_num, 3),
        "avg_speed_mps": 0.0 if ort_hiz is None else ort_hiz,
        "occupancy_pct": _normalize_occupancy_pct(data.get("doluluk_yuzde", 0.0)),
        "departed_count": data.get("departed_count", data.get("ayrilan_arac", 0)),
        "active_plan": active_plan,
    }


def validate_raw_record(payload: str | bytes | dict) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """Validate and normalize a single raw telemetry record.

    Supports both the canonical JSON contract (`contracts/traffic_raw.example.json`)
    and `simulation/trafik_verisi.py`'s Turkish keys seamlessly.
    Returns `(clean_record, None)` on success or `(None, reason)` if malformed.
    """
    if isinstance(payload, (bytes, bytearray)):
        try:
            payload = payload.decode("utf-8")
        except UnicodeDecodeError:
            return None, "invalid_utf8"

    if isinstance(payload, str):
        try:
            data = json.loads(payload)
        except json.JSONDecodeError:
            return None, "invalid_json"
    elif isinstance(payload, dict):
        data = dict(payload)
    else:
        return None, "unsupported_type"

    if not isinstance(data, dict):
        return None, "not_an_object"

    if "kavsak_id" in data and "intersection_id" not in data:
        data = _normalize_turkish_raw(data)

    for field_name in REQUIRED_RAW_FIELDS:
        if field_name not in data or data[field_name] is None or data[field_name] == "":
            return None, f"missing_{field_name}"

    try:
        sim_time_sec = float(data["sim_time_sec"])
        source_ts_ms = int(data["source_ts_ms"])
        seed = int(data["seed"])
        vehicle_count = int(data.get("vehicle_count", 0))
        halting_count = int(data.get("halting_count", 0))
        total_waiting_time_sec = float(data.get("total_waiting_time_sec", 0.0))
        avg_speed_mps = float(data.get("avg_speed_mps", 0.0))
        occupancy_pct = float(data.get("occupancy_pct", 0.0))
        departed_count = int(data.get("departed_count", 0))
    except (TypeError, ValueError):
        return None, "invalid_numeric_field"

    if sim_time_sec < 0 or vehicle_count < 0 or halting_count < 0 or departed_count < 0:
        return None, "negative_value"
    if total_waiting_time_sec < 0 or avg_speed_mps < 0:
        return None, "negative_metric"
    if occupancy_pct < 0.0 or occupancy_pct > 100.0:
        return None, "occupancy_out_of_range"

    return (
        {
            "run_id": str(data["run_id"]),
            "scenario": str(data["scenario"]),
            "mode": str(data["mode"]),
            "seed": seed,
            "intersection_id": str(data["intersection_id"]),
            "direction": str(data["direction"]),
            "sim_time_sec": sim_time_sec,
            "source_ts_ms": source_ts_ms,
            "vehicle_count": vehicle_count,
            "halting_count": halting_count,
            "total_waiting_time_sec": total_waiting_time_sec,
            "avg_speed_mps": avg_speed_mps,
            "occupancy_pct": occupancy_pct,
            "departed_count": departed_count,
            "active_plan": str(data.get("active_plan") or "PLAN_BALANCED"),
        },
        None,
    )


def aggregate_window_records(
    records: Iterable[Dict[str, Any]],
    window_sec: int = 10,
    spark_ts_ms: int = 0,
) -> List[Dict[str, Any]]:
    """Pure-Python reference implementation of tumbling-window aggregation.

    Mirrors `build_windowed_metrics_df` for fast deterministic unit testing.
    """
    buckets: Dict[Tuple, List[Dict[str, Any]]] = defaultdict(list)
    for rec in records:
        w_start = math.floor(rec["sim_time_sec"] / window_sec) * float(window_sec)
        w_end = w_start + float(window_sec)
        key = (
            rec["run_id"],
            rec["scenario"],
            rec["mode"],
            rec["seed"],
            rec["intersection_id"],
            rec["direction"],
            w_start,
            w_end,
        )
        buckets[key].append(rec)

    results: List[Dict[str, Any]] = []
    for key, rows in sorted(buckets.items()):
        run_id, scenario, mode, seed, iid, direction, w_start, w_end = key
        n = len(rows)
        total_veh = sum(r["vehicle_count"] for r in rows)
        total_wait = sum(r["total_waiting_time_sec"] for r in rows)
        avg_wait = (total_wait / total_veh) if total_veh > 0 else 0.0
        latest_row = max(rows, key=lambda r: (r["sim_time_sec"], r["source_ts_ms"]))
        results.append(
            {
                "run_id": run_id,
                "scenario": scenario,
                "mode": mode,
                "seed": seed,
                "intersection_id": iid,
                "direction": direction,
                "window_start_sec": w_start,
                "window_end_sec": w_end,
                "source_ts_ms": max(r["source_ts_ms"] for r in rows),
                "spark_ts_ms": spark_ts_ms,
                "queue_length": round(sum(r["halting_count"] for r in rows) / n, 3),
                "max_queue_length": int(max(r["halting_count"] for r in rows)),
                "avg_waiting_time_sec": round(avg_wait, 3),
                "avg_speed_mps": round(sum(r["avg_speed_mps"] for r in rows) / n, 3),
                "occupancy_pct": round(sum(r["occupancy_pct"] for r in rows) / n, 3),
                "vehicle_count_avg": round(total_veh / n, 3),
                "throughput_count": int(sum(r["departed_count"] for r in rows)),
                "records_in_window": n,
                "active_plan": latest_row["active_plan"],
            }
        )
    return results


def enrich_metrics_payload(d: Dict[str, Any]) -> Dict[str, Any]:
    """Keep canonical contract fields and attach Turkish aliases for decision_service.py."""
    out = dict(d)
    out.setdefault("max_queue_length", out.get("queue_length", 0.0))
    out["deney_id"] = out.get("run_id")
    out["senaryo"] = out.get("scenario")
    out["algoritma"] = out.get("mode")
    out["kavsak_id"] = out.get("intersection_id")
    out["serit_id"] = out.get("direction")
    out["pencere_baslangic"] = out.get("window_start_sec")
    out["pencere_bitis"] = out.get("window_end_sec")
    out["ortalama_arac_sayisi"] = out.get("vehicle_count_avg")
    out["ortalama_kuyruk"] = out.get("queue_length")
    out["maksimum_kuyruk"] = out.get("max_queue_length")
    out["ortalama_bekleme_sn"] = out.get("avg_waiting_time_sec")
    out["ortalama_hiz_m_s"] = out.get("avg_speed_mps")
    out["ortalama_doluluk_yuzde"] = out.get("occupancy_pct")
    return out


# ---------------------------------------------------------------------------
# PySpark Structured Streaming helpers (imported lazily when PySpark exists)
# ---------------------------------------------------------------------------

def get_raw_telemetry_schema():
    from pyspark.sql.types import (
        DoubleType,
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    return StructType(
        [
            # Canonical English contract fields
            StructField("run_id", StringType(), True),
            StructField("scenario", StringType(), True),
            StructField("mode", StringType(), True),
            StructField("seed", IntegerType(), True),
            StructField("intersection_id", StringType(), True),
            StructField("direction", StringType(), True),
            StructField("sim_time_sec", DoubleType(), True),
            StructField("source_ts_ms", LongType(), True),
            StructField("vehicle_count", IntegerType(), True),
            StructField("halting_count", IntegerType(), True),
            StructField("total_waiting_time_sec", DoubleType(), True),
            StructField("avg_speed_mps", DoubleType(), True),
            StructField("occupancy_pct", DoubleType(), True),
            StructField("departed_count", IntegerType(), True),
            StructField("active_plan", StringType(), True),
            # Compatibility fields from simulation/trafik_verisi.py (Turkish schema)
            StructField("deney_id", StringType(), True),
            StructField("senaryo", StringType(), True),
            StructField("algoritma", StringType(), True),
            StructField("olcum_zamani", StringType(), True),
            StructField("simulasyon_zamani", DoubleType(), True),
            StructField("kavsak_id", StringType(), True),
            StructField("serit_id", StringType(), True),
            StructField("arac_sayisi", IntegerType(), True),
            StructField("kuyruk_uzunlugu", IntegerType(), True),
            StructField("ortalama_bekleme_sn", DoubleType(), True),
            StructField("ortalama_hiz_m_s", DoubleType(), True),
            StructField("doluluk_yuzde", DoubleType(), True),
            StructField("faz", IntegerType(), True),
        ]
    )


def parse_and_tag_raw_df(kafka_df):
    """Parse raw Kafka JSON (canonical or Turkish schema) and flag malformed records."""
    from pyspark.sql import functions as F

    schema = get_raw_telemetry_schema()
    parsed = kafka_df.select(
        F.from_json(F.col("value").cast("string"), schema).alias("d"),
    )

    tr_mode = F.when(F.lower(F.col("d.algoritma")).isin("sabit", "sabit_koordineli"), F.lit("fixed")) \
        .when(F.lower(F.col("d.algoritma")).isin("adaptif", "adaptif_koordineli"), F.lit("adaptive")) \
        .otherwise(F.lower(F.col("d.algoritma")))
    tr_source_ms = (F.unix_timestamp(F.to_timestamp(F.col("d.olcum_zamani"))) * 1000).cast("bigint")
    tr_veh = F.coalesce(F.col("d.arac_sayisi"), F.lit(0))
    tr_total_wait = F.coalesce(F.col("d.ortalama_bekleme_sn"), F.lit(0.0)) * tr_veh.cast("double")
    tr_plan = F.when(F.col("d.faz").isNotNull(), F.concat(F.lit("PHASE_"), F.col("d.faz").cast("string")))
    tr_occ_raw = F.coalesce(F.col("d.doluluk_yuzde"), F.lit(0.0))
    tr_occ_pct = F.when((tr_occ_raw > 0.0) & (tr_occ_raw <= 1.0), tr_occ_raw * 100.0).otherwise(tr_occ_raw)

    normalized = parsed.select(
        F.coalesce(F.col("d.run_id"), F.col("d.deney_id")).alias("run_id"),
        F.coalesce(F.col("d.scenario"), F.upper(F.col("d.senaryo"))).alias("scenario"),
        F.coalesce(F.col("d.mode"), tr_mode).alias("mode"),
        F.coalesce(F.col("d.seed"), F.lit(42)).alias("seed"),
        F.coalesce(F.col("d.intersection_id"), F.col("d.kavsak_id")).alias("intersection_id"),
        F.coalesce(F.col("d.direction"), F.col("d.serit_id")).alias("direction"),
        F.coalesce(F.col("d.sim_time_sec"), F.col("d.simulasyon_zamani")).alias("sim_time_sec"),
        F.coalesce(F.col("d.source_ts_ms"), tr_source_ms).alias("source_ts_ms"),
        F.coalesce(F.col("d.vehicle_count"), F.col("d.arac_sayisi"), F.lit(0)).alias("vehicle_count"),
        F.coalesce(F.col("d.halting_count"), F.col("d.kuyruk_uzunlugu"), F.lit(0)).alias("halting_count"),
        F.coalesce(F.col("d.total_waiting_time_sec"), tr_total_wait, F.lit(0.0)).alias("total_waiting_time_sec"),
        F.coalesce(F.col("d.avg_speed_mps"), F.col("d.ortalama_hiz_m_s"), F.lit(0.0)).alias("avg_speed_mps"),
        F.coalesce(F.col("d.occupancy_pct"), tr_occ_pct, F.lit(0.0)).alias("occupancy_pct"),
        F.coalesce(F.col("d.departed_count"), F.lit(0)).alias("departed_count"),
        F.coalesce(F.col("d.active_plan"), tr_plan, F.lit("PLAN_BALANCED")).alias("active_plan"),
    )

    is_valid = (
        F.col("run_id").isNotNull()
        & F.col("scenario").isNotNull()
        & F.col("mode").isNotNull()
        & F.col("seed").isNotNull()
        & F.col("intersection_id").isNotNull()
        & F.col("direction").isNotNull()
        & F.col("sim_time_sec").isNotNull()
        & F.col("source_ts_ms").isNotNull()
        & (F.col("sim_time_sec") >= 0.0)
        & (F.col("vehicle_count") >= 0)
        & (F.col("halting_count") >= 0)
        & F.col("occupancy_pct").between(0.0, 100.0)
    )
    return normalized.withColumn("is_valid", is_valid)


def build_windowed_metrics_df(valid_df, window_sec: int, watermark_sec: int = 2):
    """Aggregate validated telemetry into tumbling simulation-time windows."""
    from pyspark.sql import functions as F

    with_ts = valid_df.withColumn("event_time", F.to_timestamp(F.col("sim_time_sec")))
    return (
        with_ts.withWatermark("event_time", f"{watermark_sec} seconds")
        .groupBy(
            F.window(F.col("event_time"), f"{window_sec} seconds"),
            F.col("run_id"),
            F.col("scenario"),
            F.col("mode"),
            F.col("seed"),
            F.col("intersection_id"),
            F.col("direction"),
        )
        .agg(
            F.round(F.avg(F.coalesce(F.col("halting_count"), F.lit(0))), 3).alias("queue_length"),
            F.max(F.coalesce(F.col("halting_count"), F.lit(0))).cast("int").alias("max_queue_length"),
            F.sum(F.coalesce(F.col("total_waiting_time_sec"), F.lit(0.0))).alias("_sum_wait"),
            F.sum(F.coalesce(F.col("vehicle_count"), F.lit(0))).alias("_sum_veh"),
            F.round(F.avg(F.coalesce(F.col("avg_speed_mps"), F.lit(0.0))), 3).alias("avg_speed_mps"),
            F.round(F.avg(F.coalesce(F.col("occupancy_pct"), F.lit(0.0))), 3).alias("occupancy_pct"),
            F.round(F.avg(F.coalesce(F.col("vehicle_count"), F.lit(0))), 3).alias("vehicle_count_avg"),
            F.sum(F.coalesce(F.col("departed_count"), F.lit(0))).cast("int").alias("throughput_count"),
            F.count(F.lit(1)).cast("int").alias("records_in_window"),
            F.max(F.col("source_ts_ms")).alias("source_ts_ms"),
            F.last(F.col("active_plan"), ignorenulls=True).alias("active_plan"),
        )
        .withColumn(
            "avg_waiting_time_sec",
            F.round(F.when(F.col("_sum_veh") > 0, F.col("_sum_wait") / F.col("_sum_veh")).otherwise(0.0), 3),
        )
        .withColumn("window_start_sec", F.unix_timestamp(F.col("window.start")).cast("double"))
        .withColumn("window_end_sec", F.unix_timestamp(F.col("window.end")).cast("double"))
        .drop("window", "_sum_wait", "_sum_veh")
    )
