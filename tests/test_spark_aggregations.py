"""Unit tests for Spark telemetry validation and tumbling-window aggregation."""

from __future__ import annotations

import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "spark"))

from aggregations import (
    aggregate_window_records,
    enrich_metrics_payload,
    validate_raw_record,
)


def test_validate_raw_record_accepts_contract_example() -> None:
    sample = (REPO_ROOT / "contracts" / "traffic_raw.example.json").read_text(encoding="utf-8")
    clean, err = validate_raw_record(sample)
    assert err is None
    assert clean is not None
    assert clean["intersection_id"] == "K1"
    assert clean["scenario"] == "S2"
    assert clean["occupancy_pct"] == 66.4


def test_validate_raw_record_rejects_malformed_inputs() -> None:
    bad_json, err1 = validate_raw_record("{broken json")
    assert bad_json is None and err1 == "invalid_json"

    missing_field, err2 = validate_raw_record(json.dumps({"run_id": "r1", "scenario": "S1"}))
    assert missing_field is None and err2 is not None and err2.startswith("missing_")

    bad_occ, err3 = validate_raw_record(
        json.dumps(
            {
                "run_id": "r1",
                "scenario": "S1",
                "mode": "adaptive",
                "seed": 11,
                "intersection_id": "K2",
                "direction": "main",
                "sim_time_sec": 12.0,
                "source_ts_ms": 1000,
                "occupancy_pct": 140.0,
            }
        )
    )
    assert bad_occ is None and err3 == "occupancy_out_of_range"

    neg_veh, err4 = validate_raw_record(
        json.dumps(
            {
                "run_id": "r1",
                "scenario": "S1",
                "mode": "adaptive",
                "seed": 11,
                "intersection_id": "K3",
                "direction": "side",
                "sim_time_sec": 12.0,
                "source_ts_ms": 1000,
                "vehicle_count": -3,
            }
        )
    )
    assert neg_veh is None and err4 == "negative_value"


def test_aggregate_window_records_computes_exact_metrics() -> None:
    rows = [
        {
            "run_id": "S2_adaptive_seed11",
            "scenario": "S2",
            "mode": "adaptive",
            "seed": 11,
            "intersection_id": "K1",
            "direction": "main",
            "sim_time_sec": 11.0,
            "source_ts_ms": 1000,
            "vehicle_count": 10,
            "halting_count": 4,
            "total_waiting_time_sec": 100.0,
            "avg_speed_mps": 4.0,
            "occupancy_pct": 40.0,
            "departed_count": 2,
            "active_plan": "PLAN_BALANCED",
        },
        {
            "run_id": "S2_adaptive_seed11",
            "scenario": "S2",
            "mode": "adaptive",
            "seed": 11,
            "intersection_id": "K1",
            "direction": "main",
            "sim_time_sec": 19.0,
            "source_ts_ms": 9000,
            "vehicle_count": 20,
            "halting_count": 10,
            "total_waiting_time_sec": 500.0,
            "avg_speed_mps": 2.0,
            "occupancy_pct": 80.0,
            "departed_count": 3,
            "active_plan": "PLAN_MAIN_PRIORITY",
        },
        {
            "run_id": "S2_adaptive_seed11",
            "scenario": "S2",
            "mode": "adaptive",
            "seed": 11,
            "intersection_id": "K2",
            "direction": "side",
            "sim_time_sec": 21.0,
            "source_ts_ms": 11000,
            "vehicle_count": 5,
            "halting_count": 1,
            "total_waiting_time_sec": 10.0,
            "avg_speed_mps": 8.0,
            "occupancy_pct": 15.0,
            "departed_count": 1,
            "active_plan": "PLAN_BALANCED",
        },
    ]
    out = aggregate_window_records(rows, window_sec=10, spark_ts_ms=9999)
    assert len(out) == 2

    k1 = out[0]
    assert k1["intersection_id"] == "K1"
    assert k1["window_start_sec"] == 10.0 and k1["window_end_sec"] == 20.0
    assert k1["queue_length"] == 7.0
    assert k1["avg_waiting_time_sec"] == 20.0  # (100+500)/(10+20)
    assert k1["avg_speed_mps"] == 3.0
    assert k1["occupancy_pct"] == 60.0
    assert k1["throughput_count"] == 5
    assert k1["source_ts_ms"] == 9000
    assert k1["spark_ts_ms"] == 9999
    assert k1["active_plan"] == "PLAN_MAIN_PRIORITY"


def test_validate_raw_record_accepts_teammate_turkish_schema() -> None:
    empty_lane = {
        "deney_id": "S1-sabit-42-20261222-120000",
        "senaryo": "S1",
        "algoritma": "sabit",
        "olcum_zamani": "2026-12-22T12:00:10Z",
        "simulasyon_zamani": 10.0,
        "kavsak_id": "K4",
        "serit_id": "edge_1_0",
        "arac_sayisi": 0,
        "kuyruk_uzunlugu": 0,
        "ortalama_bekleme_sn": 0,
        "ortalama_hiz_m_s": None,
        "doluluk_yuzde": 0.0,
        "co2_mg_s": 0.0,
        "faz": 2,
    }
    clean1, err1 = validate_raw_record(empty_lane)
    assert err1 is None and clean1 is not None
    assert clean1["run_id"] == "S1-sabit-42-20261222-120000"
    assert clean1["mode"] == "fixed"
    assert clean1["intersection_id"] == "K4"
    assert clean1["direction"] == "edge_1_0"
    assert clean1["avg_speed_mps"] == 0.0
    assert clean1["active_plan"] == "PHASE_2"

    busy_lane = dict(
        empty_lane,
        algoritma="adaptif",
        kavsak_id="K5",
        arac_sayisi=6,
        kuyruk_uzunlugu=4,
        ortalama_bekleme_sn=12.5,
        ortalama_hiz_m_s=3.2,
        doluluk_yuzde=54.0,
    )
    clean2, err2 = validate_raw_record(busy_lane)
    assert err2 is None and clean2 is not None
    assert clean2["mode"] == "adaptive"
    assert clean2["total_waiting_time_sec"] == 75.0
    assert clean2["avg_speed_mps"] == 3.2
    assert clean2["source_ts_ms"] > 0


def test_streaming_uses_append_mode_for_deduplicated_windows() -> None:
    streaming_src = (REPO_ROOT / "spark" / "streaming.py").read_text(encoding="utf-8")
    assert 'windowed.writeStream.outputMode("append")' in streaming_src
    assert 'windowed.writeStream.outputMode("update")' not in streaming_src


def test_occupancy_fraction_normalized_and_dual_output_keys() -> None:
    frac_row = {
        "deney_id": "S2-adaptif_koordineli-42-20261223",
        "senaryo": "S2",
        "algoritma": "adaptif_koordineli",
        "olcum_zamani": "2026-12-23T10:00:10Z",
        "simulasyon_zamani": 12.0,
        "kavsak_id": "K3",
        "serit_id": "lane_0",
        "arac_sayisi": 4,
        "kuyruk_uzunlugu": 3,
        "ortalama_bekleme_sn": 10.0,
        "ortalama_hiz_m_s": 2.5,
        "doluluk_yuzde": 0.42,
        "faz": 0,
    }
    clean, err = validate_raw_record(frac_row)
    assert err is None and clean is not None
    assert clean["mode"] == "adaptive"
    assert clean["occupancy_pct"] == 42.0

    win = aggregate_window_records([clean], window_sec=10, spark_ts_ms=5555)[0]
    assert win["max_queue_length"] == 3
    enriched = enrich_metrics_payload(win)
    for key in (
        "deney_id",
        "kavsak_id",
        "serit_id",
        "pencere_baslangic",
        "pencere_bitis",
        "ortalama_kuyruk",
        "maksimum_kuyruk",
        "ortalama_bekleme_sn",
        "ortalama_hiz_m_s",
        "ortalama_doluluk_yuzde",
    ):
        assert key in enriched
    assert enriched["maksimum_kuyruk"] == 3
