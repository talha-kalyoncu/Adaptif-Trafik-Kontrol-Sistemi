"""Spark Structured Streaming runtime for Grup 41 Member 2 (Data Platform).

- Consumes raw traffic telemetry from Kafka (`TOPIC_RAW`).
- Handles malformed JSON / invalid records without crashing the stream.
- Computes short tumbling-window traffic indicators per intersection & direction.
- Publishes windowed summaries to Kafka (`TOPIC_METRICS`) for Member 1's decision service.
- Records micro-batch throughput & continuity health metrics into ClickHouse.
- Strictly NO signal control, threshold logic, or TraCI calls.
"""

from __future__ import annotations

import json
import logging
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from aggregations import (
    build_windowed_metrics_df,
    enrich_metrics_payload,
    parse_and_tag_raw_df,
)
from config.loader import load_platform_config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [spark-streaming] %(levelname)s %(message)s",
)
logger = logging.getLogger("spark-streaming")


def _post_stream_health(cfg, row: dict) -> None:
    table = cfg.table_name("stream_health")
    try:
        resp = requests.post(
            f"{cfg.clickhouse_url}/",
            params={"query": f"INSERT INTO {cfg.clickhouse_db}.{table} FORMAT JSONEachRow"},
            data=(json.dumps(row) + "\n").encode("utf-8"),
            auth=(cfg.clickhouse_user, cfg.clickhouse_password),
            timeout=5,
        )
        if resp.status_code >= 300:
            logger.warning("ClickHouse stream_health insert failed (%s): %s", resp.status_code, resp.text[:200])
    except requests.RequestException as exc:
        logger.warning("ClickHouse unreachable during stream_health insert: %s", exc)


def main() -> None:
    cfg = load_platform_config()
    logger.info(
        "Starting Spark Streaming | broker=%s | in=%s | out=%s | window=%ds",
        cfg.kafka_bootstrap_servers,
        cfg.topic_raw,
        cfg.topic_metrics,
        cfg.window_duration_sec,
    )

    spark = (
        SparkSession.builder.appName("Grup41AdaptiveTrafficAnalytics")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka_raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap_servers)
        .option("subscribe", cfg.topic_raw)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    tagged = parse_and_tag_raw_df(kafka_raw)

    # Track malformed records on raw micro-batches cleanly via a parallel lightweight sink
    def record_raw_health(batch_df: DataFrame, batch_id: int) -> None:
        t0 = time.time()
        stats = batch_df.agg(
            F.count(F.lit(1)).alias("total"),
            F.sum(F.when(~F.col("is_valid"), 1).otherwise(0)).alias("malformed"),
            F.countDistinct(F.when(F.col("is_valid"), F.col("intersection_id"))).alias("intersections"),
            F.last(F.when(F.col("is_valid"), F.col("run_id")), ignorenulls=True).alias("run_id"),
        ).collect()[0]

        total = int(stats["total"] or 0)
        if total == 0:
            return
        malformed = int(stats["malformed"] or 0)
        duration_ms = max(1.0, (time.time() - t0) * 1000.0)
        health_row = {
            "ts": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
            "run_id": str(stats["run_id"] or cfg.run_id),
            "batch_id": int(batch_id),
            "records_in_batch": total,
            "malformed_records": malformed,
            "batch_duration_ms": round(duration_ms, 2),
            "records_per_sec": round(total / (duration_ms / 1000.0), 2),
            "active_intersections": int(stats["intersections"] or 0),
        }
        _post_stream_health(cfg, health_row)
        logger.info(
            "Health batch %d | total=%d | malformed=%d | dur=%.1fms | rate=%.1f rec/s",
            batch_id,
            total,
            malformed,
            duration_ms,
            health_row["records_per_sec"],
        )

    valid_only = tagged.filter(F.col("is_valid")).drop("is_valid")
    windowed = build_windowed_metrics_df(
        valid_only,
        window_sec=cfg.window_duration_sec,
        watermark_sec=cfg.watermark_sec,
    )

    def publish_windowed(batch_df: DataFrame, batch_id: int) -> None:
        rows = batch_df.collect()
        if not rows:
            return
        spark_ts_ms = int(time.time() * 1000)
        kafka_rows = []
        for r in rows:
            d = r.asDict()
            d["spark_ts_ms"] = spark_ts_ms
            d["active_plan"] = d.get("active_plan") or "PLAN_BALANCED"
            enriched = enrich_metrics_payload(d)
            kafka_rows.append((str(enriched["intersection_id"]), json.dumps(enriched, ensure_ascii=False)))

        out_df = spark.createDataFrame(kafka_rows, ["key", "value"])
        (
            out_df.write.format("kafka")
            .option("kafka.bootstrap.servers", cfg.kafka_bootstrap_servers)
            .option("topic", cfg.topic_metrics)
            .save()
        )
        logger.info("Published %d windowed metric records (batch %d)", len(kafka_rows), batch_id)

    health_query = (
        tagged.writeStream.outputMode("append")
        .foreachBatch(record_raw_health)
        .option("checkpointLocation", "/tmp/spark-checkpoint-health")
        .trigger(processingTime=f"{cfg.trigger_interval_sec} seconds")
        .start()
    )

    metrics_query = (
        windowed.writeStream.outputMode("append")
        .foreachBatch(publish_windowed)
        .option("checkpointLocation", "/tmp/spark-checkpoint-metrics")
        .trigger(processingTime=f"{cfg.trigger_interval_sec} seconds")
        .start()
    )

    spark.streams.awaitAnyTermination()
    health_query.stop()
    metrics_query.stop()


if __name__ == "__main__":
    main()
