CREATE DATABASE IF NOT EXISTS traffic_db;

-- 1. Windowed traffic metrics emitted by Spark Structured Streaming (traffic.metrics)
CREATE TABLE IF NOT EXISTS traffic_db.windowed_metrics (
    ts                    DateTime64(3, 'UTC') DEFAULT now64(3),
    run_id                String,
    scenario              LowCardinality(String),
    mode                  LowCardinality(String),
    seed                  UInt32,
    intersection_id       LowCardinality(String),
    direction             LowCardinality(String),
    window_start_sec      Float64,
    window_end_sec        Float64,
    source_ts_ms          Int64,
    spark_ts_ms           Int64,
    queue_length          Float64,
    avg_waiting_time_sec  Float64,
    avg_speed_mps         Float64,
    occupancy_pct         Float64,
    vehicle_count_avg     Float64,
    throughput_count      UInt32,
    records_in_window     UInt32,
    active_plan           LowCardinality(String)
) ENGINE = MergeTree()
ORDER BY (run_id, intersection_id, direction, window_end_sec);

-- 2. Decision commands emitted by Member 1's decision service (traffic.commands)
CREATE TABLE IF NOT EXISTS traffic_db.control_commands (
    ts                    DateTime64(3, 'UTC') DEFAULT now64(3),
    decision_id           String,
    run_id                String,
    scenario              LowCardinality(String),
    mode                  LowCardinality(String),
    seed                  UInt32,
    intersection_id       LowCardinality(String),
    window_end_sec        Float64,
    congestion_level      LowCardinality(String),
    previous_plan         LowCardinality(String),
    selected_plan         LowCardinality(String),
    reason                String,
    source_ts_ms          Int64,
    decided_ts_ms         Int64
) ENGINE = MergeTree()
ORDER BY (run_id, intersection_id, ts);

-- 3. Applied signal-plan events + end-to-end latency correlation (traffic.events)
CREATE TABLE IF NOT EXISTS traffic_db.applied_events (
    ts                    DateTime64(3, 'UTC') DEFAULT now64(3),
    decision_id           String,
    run_id                String,
    scenario              LowCardinality(String),
    mode                  LowCardinality(String),
    seed                  UInt32,
    intersection_id       LowCardinality(String),
    sim_time_sec          Float64,
    previous_plan         LowCardinality(String),
    applied_plan          LowCardinality(String),
    safe_phase_applied    UInt8,
    source_ts_ms          Int64,
    decided_ts_ms         Int64,
    applied_ts_ms         Int64,
    end_to_end_latency_ms Float64
) ENGINE = MergeTree()
ORDER BY (run_id, intersection_id, ts);

-- 4. Stream throughput, malformed records & continuity telemetry (Spark micro-batches)
CREATE TABLE IF NOT EXISTS traffic_db.stream_health (
    ts                    DateTime64(3, 'UTC') DEFAULT now64(3),
    run_id                String,
    batch_id              UInt64,
    records_in_batch      UInt32,
    malformed_records     UInt32,
    batch_duration_ms     Float64,
    records_per_sec       Float64,
    active_intersections  UInt16
) ENGINE = MergeTree()
ORDER BY (run_id, ts);

-- 5. Aggregated 18-run experiment summary table (traffic KPIs + system KPIs)
CREATE TABLE IF NOT EXISTS traffic_db.experiment_summary (
    completed_at             DateTime64(3, 'UTC') DEFAULT now64(3),
    run_id                   String,
    scenario                 LowCardinality(String),
    mode                     LowCardinality(String),
    seed                     UInt32,
    sim_duration_sec         Float64,
    avg_waiting_time_sec     Float64,
    avg_queue_length_veh     Float64,
    avg_travel_time_sec      Float64,
    throughput_veh_per_hour  Float64,
    avg_speed_mps            Float64,
    avg_stops_per_veh        Float64,
    mean_e2e_latency_ms      Float64,
    p95_e2e_latency_ms       Float64,
    avg_records_per_sec      Float64,
    window_continuity_pct    Float64
) ENGINE = MergeTree()
ORDER BY (scenario, mode, seed, completed_at);
