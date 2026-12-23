"""System performance metrics calculator (latency, throughput, stream continuity).

Reads either ClickHouse (`applied_events`, `stream_health`, `windowed_metrics`)
or local JSON snapshots and exports `results/system_metrics_summary.csv` & `.md`.
"""

from __future__ import annotations

import argparse
import csv
import json
import statistics
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any, Dict, Iterable, List

import requests

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))
from config.loader import load_platform_config


def _percentile(values: List[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = (len(ordered) - 1) * (pct / 100.0)
    lo = int(idx)
    hi = min(lo + 1, len(ordered) - 1)
    if lo == hi:
        return ordered[lo]
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (idx - lo)


def compute_system_metrics(
    applied_events: Iterable[Dict[str, Any]],
    stream_health: Iterable[Dict[str, Any]],
    windowed_metrics: Iterable[Dict[str, Any]],
    expected_sim_duration_sec: int = 2400,
    window_duration_sec: int = 10,
    expected_intersections: int = 5,
    expected_directions: int = 2,
    expected_series: int | None = None,
) -> List[Dict[str, Any]]:
    """Aggregate per-run latency, processing rate, malformed rate, and continuity."""
    lat_by_run: Dict[str, List[float]] = defaultdict(list)
    rate_by_run: Dict[str, List[float]] = defaultdict(list)
    rec_by_run: Dict[str, int] = defaultdict(int)
    bad_by_run: Dict[str, int] = defaultdict(int)
    win_by_run: Dict[str, set] = defaultdict(set)

    for ev in applied_events:
        rid = str(ev["run_id"])
        lat = float(ev.get("end_to_end_latency_ms", 0.0))
        if lat > 0:
            lat_by_run[rid].append(lat)

    for sh in stream_health:
        rid = str(sh["run_id"])
        rate_by_run[rid].append(float(sh.get("records_per_sec", 0.0)))
        rec_by_run[rid] += int(sh.get("records_in_batch", 0))
        bad_by_run[rid] += int(sh.get("malformed_records", 0))

    for wm in windowed_metrics:
        rid = str(wm["run_id"])
        key = (
            str(wm["intersection_id"]),
            str(wm.get("direction", "main")),
            float(wm["window_end_sec"]),
        )
        win_by_run[rid].add(key)

    series_count = (
        max(1, expected_series)
        if expected_series is not None
        else max(1, expected_intersections) * max(1, expected_directions)
    )
    expected_windows_per_run = (
        int(expected_sim_duration_sec / max(1, window_duration_sec)) * series_count
    )
    all_runs = sorted(set(lat_by_run) | set(rate_by_run) | set(win_by_run))
    rows: List[Dict[str, Any]] = []
    for rid in all_runs:
        lats = lat_by_run.get(rid, [])
        rates = rate_by_run.get(rid, [])
        total_rec = rec_by_run.get(rid, 0)
        bad_rec = bad_by_run.get(rid, 0)
        observed_win = len(win_by_run.get(rid, set()))
        continuity = min(100.0, (observed_win / max(1, expected_windows_per_run)) * 100.0)
        malformed_pct = (bad_rec / total_rec * 100.0) if total_rec > 0 else 0.0

        rows.append(
            {
                "run_id": rid,
                "applied_switches": len(lats),
                "mean_e2e_latency_ms": round(statistics.mean(lats), 2) if lats else 0.0,
                "median_e2e_latency_ms": round(statistics.median(lats), 2) if lats else 0.0,
                "p95_e2e_latency_ms": round(_percentile(lats, 95), 2) if lats else 0.0,
                "max_e2e_latency_ms": round(max(lats), 2) if lats else 0.0,
                "avg_records_per_sec": round(statistics.mean(rates), 2) if rates else 0.0,
                "total_records": total_rec,
                "malformed_records": bad_rec,
                "malformed_record_pct": round(malformed_pct, 2),
                "observed_windows": observed_win,
                "expected_windows": expected_windows_per_run,
                "window_continuity_pct": round(continuity, 2),
            }
        )
    return rows


def _query_ch(cfg, sql: str) -> List[Dict[str, Any]]:
    resp = requests.get(
        f"{cfg.clickhouse_url}/",
        params={"query": f"{sql} FORMAT JSON"},
        auth=(cfg.clickhouse_user, cfg.clickhouse_password),
        timeout=15,
    )
    resp.raise_for_status()
    return list(resp.json().get("data", []))


def export_system_metrics(rows: List[Dict[str, Any]], out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    csv_path = out_dir / "system_metrics_summary.csv"
    md_path = out_dir / "system_metrics_summary.md"

    fieldnames = [
        "run_id",
        "applied_switches",
        "mean_e2e_latency_ms",
        "median_e2e_latency_ms",
        "p95_e2e_latency_ms",
        "max_e2e_latency_ms",
        "avg_records_per_sec",
        "total_records",
        "malformed_records",
        "malformed_record_pct",
        "observed_windows",
        "expected_windows",
        "window_continuity_pct",
    ]
    with open(csv_path, "w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    md_lines = [
        "| Koşu (`run_id`) | Plan Değişimi | Ort. E2E (ms) | Medyan (ms) | P95 (ms) | Max (ms) | Ort. Kayıt/sn | Hatalı (%) | Süreklilik (%) |",
        "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
    ]
    for r in rows:
        md_lines.append(
            f"| `{r['run_id']}` | {r['applied_switches']} | {r['mean_e2e_latency_ms']:.2f} | "
            f"{r['median_e2e_latency_ms']:.2f} | {r['p95_e2e_latency_ms']:.2f} | {r['max_e2e_latency_ms']:.2f} | "
            f"{r['avg_records_per_sec']:.2f} | {r['malformed_record_pct']:.2f}% | {r['window_continuity_pct']:.2f}% |"
        )
    md_path.write_text("\n".join(md_lines) + "\n", encoding="utf-8")
    print(f"Exported system metrics to {csv_path} and {md_path}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Compute Member 2 system performance metrics.")
    parser.add_argument("--from-json", help="Path to local JSON bundle with applied_events/stream_health/windowed_metrics.")
    parser.add_argument("--out-dir", default=str(REPO_ROOT / "results"))
    args = parser.parse_args()

    cfg = load_platform_config()
    if args.from_json:
        bundle = json.loads(Path(args.from_json).read_text(encoding="utf-8"))
        events = bundle.get("applied_events", [])
        health = bundle.get("stream_health", [])
        windows = bundle.get("windowed_metrics", [])
    else:
        events = _query_ch(cfg, f"SELECT * FROM {cfg.clickhouse_db}.{cfg.table_name('applied_events')}")
        health = _query_ch(cfg, f"SELECT * FROM {cfg.clickhouse_db}.{cfg.table_name('stream_health')}")
        windows = _query_ch(cfg, f"SELECT run_id, intersection_id, direction, window_end_sec FROM {cfg.clickhouse_db}.{cfg.table_name('windowed_metrics')}")

    rows = compute_system_metrics(
        events,
        health,
        windows,
        expected_sim_duration_sec=cfg.expected_sim_duration_sec,
        window_duration_sec=cfg.window_duration_sec,
        expected_intersections=len(cfg.intersections),
        expected_directions=len(cfg.directions),
        expected_series=cfg.expected_lanes,
    )
    export_system_metrics(rows, Path(args.out_dir))


if __name__ == "__main__":
    main()
