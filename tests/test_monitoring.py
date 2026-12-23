"""Unit tests for system performance metrics and 18-run comparison generator."""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "monitoring"))

from comparison import (
    compute_comparison_table,
    export_figures,
    export_tables,
    normalize_experiment_df,
)
from system_metrics import compute_system_metrics, export_system_metrics


def test_system_metrics_calculation_and_export(tmp_path: Path) -> None:
    events = [
        {"run_id": "S2_adaptive_seed11", "end_to_end_latency_ms": 400.0},
        {"run_id": "S2_adaptive_seed11", "end_to_end_latency_ms": 600.0},
        {"run_id": "S2_adaptive_seed11", "end_to_end_latency_ms": 1000.0},
    ]
    health = [
        {"run_id": "S2_adaptive_seed11", "records_per_sec": 12.0, "records_in_batch": 20, "malformed_records": 1},
        {"run_id": "S2_adaptive_seed11", "records_per_sec": 18.0, "records_in_batch": 20, "malformed_records": 1},
    ]
    windows = [
        {"run_id": "S2_adaptive_seed11", "intersection_id": iid, "direction": d, "window_end_sec": float(t)}
        for t in (10, 20, 30)
        for iid in ("K1", "K2", "K3")
        for d in ("main", "side")
    ]
    rows = compute_system_metrics(
        events,
        health,
        windows,
        expected_sim_duration_sec=30,
        window_duration_sec=10,
        expected_intersections=3,
        expected_directions=2,
    )
    assert len(rows) == 1
    r = rows[0]
    assert r["applied_switches"] == 3
    assert r["median_e2e_latency_ms"] == 600.0
    assert r["avg_records_per_sec"] == 15.0
    assert r["malformed_record_pct"] == 5.0
    assert r["window_continuity_pct"] == 100.0

    export_system_metrics(rows, tmp_path)
    assert (tmp_path / "system_metrics_summary.csv").exists()
    assert (tmp_path / "system_metrics_summary.md").exists()


def test_comparison_18_runs_tables_and_figures(tmp_path: Path) -> None:
    data = []
    for scenario in ("S1", "S2", "S3"):
        for mode in ("fixed", "adaptive"):
            factor = 0.8 if mode == "adaptive" else 1.0
            for seed in (11, 22, 33):
                jitter = (seed - 22) * 0.05
                data.append(
                    {
                        "run_id": f"{scenario}_{mode}_seed{seed}",
                        "scenario": scenario,
                        "mode": mode,
                        "seed": seed,
                        "avg_waiting_time_sec": 30.0 * factor + jitter,
                        "avg_queue_length_veh": 8.0 * factor + jitter,
                        "avg_travel_time_sec": 120.0 * factor + jitter,
                        "throughput_veh_per_hour": 1400.0 / factor + jitter * 10,
                        "avg_speed_mps": 7.5 / factor + jitter * 0.1,
                        "avg_stops_per_veh": 1.2 * factor + jitter * 0.01,
                        "mean_e2e_latency_ms": 620.0 if mode == "adaptive" else 0.0,
                        "p95_e2e_latency_ms": 910.0 if mode == "adaptive" else 0.0,
                    }
                )
    df = pd.DataFrame(data)
    assert len(df) == 18

    comp = compute_comparison_table(df)
    assert len(comp) == 18  # 3 scenarios x 6 metrics
    assert all(comp["improvement_pct"] > 0)

    export_tables(comp, tmp_path)
    export_figures(df, comp, tmp_path / "figures")

    for name in ("comparison_table.csv", "comparison_table.md", "comparison_table.tex"):
        assert (tmp_path / name).exists()
    expected_figs = (
        "waiting_time_comparison.png",
        "queue_length_comparison.png",
        "travel_time_comparison.png",
        "stops_comparison.png",
        "throughput_comparison.png",
        "speed_comparison.png",
        "system_latency_overview.png",
    )
    for fig_name in expected_figs:
        assert (tmp_path / "figures" / fig_name).exists()


def test_comparison_reads_teammate_semicolon_turkish_csv(tmp_path: Path) -> None:
    csv_path = tmp_path / "deney_ozetleri.csv"
    lines = [
        "deney_id;senaryo;algoritma;seed;simulasyon_suresi;arac_sayisi;tamamlanan;ortalama_bekleme_sn;ortalama_yolculuk_sn;ortalama_hiz_m_s;ortalama_kuyruk;toplam_durma_sayisi;throughput_arac_saat"
    ]
    for sc in ("S1", "S2", "S3"):
        for alg, mult in (("sabit_koordineli", 1.0), ("adaptif_koordineli", 0.85)):
            for seed in (42, 43, 44):
                lines.append(
                    f"{sc}-{alg}-{seed};{sc};{alg};{seed};2400;1000;950;{25.0*mult:.2f};{110.0*mult:.2f};{8.0/mult:.2f};{6.0*mult:.2f};{int(900*mult)};{1400/mult:.2f}"
                )
    csv_path.write_text("\n".join(lines) + "\n", encoding="utf-8-sig")

    raw_df = pd.read_csv(csv_path, sep=None, engine="python", encoding="utf-8-sig")
    norm_df = normalize_experiment_df(raw_df)
    assert set(norm_df["mode"].unique()) == {"fixed", "adaptive"}

    comp = compute_comparison_table(norm_df)
    assert len(comp) == 18
    assert all(comp["improvement_pct"] > 0)

    export_tables(comp, tmp_path / "out")
    export_figures(norm_df, comp, tmp_path / "out" / "figures")
    assert (tmp_path / "out" / "comparison_table.tex").exists()
    assert (tmp_path / "out" / "figures" / "waiting_time_comparison.png").exists()
