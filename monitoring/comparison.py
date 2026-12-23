"""18-run comparison table and publication chart generator (Grup 41 Member 2).

Combines Member 1's 18 traffic experiment runs (S1/S2/S3 x fixed/adaptive x 3 seeds)
with Member 2's system metrics (end-to-end latency, throughput, continuity) to export:
- `results/comparison_table.csv`
- `results/comparison_table.md`
- `results/comparison_table.tex`
- High-DPI comparison figures in `results/figures/*.png`
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import List

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import requests

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))
from config.loader import load_platform_config

METRICS = [
    ("avg_waiting_time_sec", "Ort. Bekleme Süresi (sn)", True),
    ("avg_queue_length_veh", "Ort. Kuyruk Uzunluğu (araç)", True),
    ("avg_travel_time_sec", "Ort. Seyahat Süresi (sn)", True),
    ("throughput_veh_per_hour", "Throughput (araç/saat)", False),
    ("avg_speed_mps", "Ortalama Hız (m/s)", False),
    ("avg_stops_per_veh", "Araç Başına Duruş Sayısı", True),
]

SCENARIO_LABELS = {
    "S1": "S1 Normal Trafik",
    "S2": "S2 Ani Talep Artışı",
    "S3": "S3 Şerit Kapasitesi Azalması",
}


def _load_from_clickhouse() -> pd.DataFrame:
    cfg = load_platform_config()
    tbl = cfg.table_name("experiment_summary")
    resp = requests.get(
        f"{cfg.clickhouse_url}/",
        params={"query": f"SELECT * FROM {cfg.clickhouse_db}.{tbl} FORMAT JSON"},
        auth=(cfg.clickhouse_user, cfg.clickhouse_password),
        timeout=15,
    )
    resp.raise_for_status()
    return pd.DataFrame(resp.json().get("data", []))


def _load_from_json_dir(directory: Path) -> pd.DataFrame:
    rows: List[dict] = []
    for p in sorted(directory.glob("*.json")):
        rows.append(json.loads(p.read_text(encoding="utf-8")))
    return pd.DataFrame(rows)


def normalize_experiment_df(df: pd.DataFrame) -> pd.DataFrame:
    """Normalize both canonical English and teammate Turkish CSV schemas."""
    out = df.copy()
    rename_map = {
        "deney_id": "run_id",
        "senaryo": "scenario",
        "algoritma": "mode",
        "ortalama_bekleme_sn": "avg_waiting_time_sec",
        "ortalama_kuyruk": "avg_queue_length_veh",
        "ortalama_yolculuk_sn": "avg_travel_time_sec",
        "throughput_arac_saat": "throughput_veh_per_hour",
        "ortalama_hiz_m_s": "avg_speed_mps",
    }
    for src, dst in rename_map.items():
        if src in out.columns and dst not in out.columns:
            out = out.rename(columns={src: dst})

    if "control_mode" in out.columns and "mode" not in out.columns:
        out = out.rename(columns={"control_mode": "mode"})

    if "mode" in out.columns:
        mode_map = {
            "sabit": "fixed",
            "sabit_koordineli": "fixed",
            "fixed": "fixed",
            "adaptif": "adaptive",
            "adaptif_koordineli": "adaptive",
            "adaptive": "adaptive",
        }
        out["mode"] = out["mode"].astype(str).str.strip().str.lower().map(lambda m: mode_map.get(m, m))

    if "scenario" in out.columns:
        out["scenario"] = out["scenario"].astype(str).str.strip().str.upper()

    if "avg_stops_per_veh" not in out.columns and "toplam_durma_sayisi" in out.columns and "arac_sayisi" in out.columns:
        veh = pd.to_numeric(out["arac_sayisi"], errors="coerce").replace(0, np.nan)
        stops = pd.to_numeric(out["toplam_durma_sayisi"], errors="coerce")
        out["avg_stops_per_veh"] = (stops / veh).fillna(0.0)

    for col, _lbl, _low in METRICS:
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce")
    return out


def compute_comparison_table(df: pd.DataFrame) -> pd.DataFrame:
    df = normalize_experiment_df(df)
    mode_col = "mode"
    rows = []
    for scenario in sorted(df["scenario"].unique()):
        sub = df[df["scenario"] == scenario]
        fixed = sub[sub[mode_col] == "fixed"]
        adaptive = sub[sub[mode_col] == "adaptive"]
        if fixed.empty or adaptive.empty:
            continue

        for col, label, lower_is_better in METRICS:
            if col not in df.columns:
                continue
            f_mean, f_std = float(fixed[col].mean()), float(fixed[col].std(ddof=0))
            a_mean, a_std = float(adaptive[col].mean()), float(adaptive[col].std(ddof=0))
            if f_mean != 0:
                pct_change = ((a_mean - f_mean) / abs(f_mean)) * 100.0
                improvement = -pct_change if lower_is_better else pct_change
            else:
                improvement = 0.0

            rows.append(
                {
                    "scenario": scenario,
                    "scenario_label": SCENARIO_LABELS.get(scenario, scenario),
                    "metric_key": col,
                    "metric_label": label,
                    "fixed_mean": round(f_mean, 2),
                    "fixed_std": round(f_std, 2),
                    "adaptive_mean": round(a_mean, 2),
                    "adaptive_std": round(a_std, 2),
                    "improvement_pct": round(improvement, 2),
                    "n_fixed": len(fixed),
                    "n_adaptive": len(adaptive),
                }
            )
    return pd.DataFrame(rows)


def export_tables(comp: pd.DataFrame, out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    comp.to_csv(out_dir / "comparison_table.csv", index=False)

    md_lines = [
        "| Senaryo | Metrik | Sabit Zamanlı (Ort ± SS) | Adaptif Eşik Tabanlı (Ort ± SS) | İyileşme (%) |",
        "| :--- | :--- | :---: | :---: | :---: |",
    ]
    tex_lines = [
        r"\begin{table}[htbp]",
        r"\centering",
        r"\caption{Sabit Zamanlı ve Eşik Tabanlı Adaptif Kontrol Karşılaştırması (3 Tohum Ortalaması)}",
        r"\label{tab:grup41_comparison}",
        r"\begin{tabular}{llccc}",
        r"\hline",
        r"\textbf{Senaryo} & \textbf{Metrik} & \textbf{Sabit Zamanlı} & \textbf{Adaptif Kontrol} & \textbf{İyileşme (\%)} \\",
        r"\hline",
    ]
    for _, r in comp.iterrows():
        sign = "+" if r["improvement_pct"] >= 0 else ""
        md_lines.append(
            f"| {r['scenario_label']} | {r['metric_label']} | "
            f"{r['fixed_mean']:.2f} ± {r['fixed_std']:.2f} | "
            f"{r['adaptive_mean']:.2f} ± {r['adaptive_std']:.2f} | "
            f"{sign}{r['improvement_pct']:.2f}% |"
        )
        tex_lines.append(
            f"{r['scenario_label']} & {r['metric_label']} & "
            f"${r['fixed_mean']:.2f} \\pm {r['fixed_std']:.2f}$ & "
            f"${r['adaptive_mean']:.2f} \\pm {r['adaptive_std']:.2f}$ & "
            f"${sign}{r['improvement_pct']:.2f}\\%$ \\\\"
        )
    tex_lines.extend([r"\hline", r"\end{tabular}", r"\end{table}"])
    (out_dir / "comparison_table.md").write_text("\n".join(md_lines) + "\n", encoding="utf-8")
    (out_dir / "comparison_table.tex").write_text("\n".join(tex_lines) + "\n", encoding="utf-8")


def _plot_bar(comp: pd.DataFrame, metric_key: str, title: str, ylabel: str, out_path: Path) -> None:
    sub = comp[comp["metric_key"] == metric_key]
    if sub.empty:
        return
    labels = list(sub["scenario_label"])
    x = np.arange(len(labels))
    width = 0.36

    fig, ax = plt.subplots(figsize=(8.4, 4.6), dpi=180)
    ax.bar(x - width / 2, sub["fixed_mean"], width, yerr=sub["fixed_std"], capsize=4, label="Sabit Zamanlı", color="#6c757d")
    bars = ax.bar(x + width / 2, sub["adaptive_mean"], width, yerr=sub["adaptive_std"], capsize=4, label="Adaptif Eşik Tabanlı", color="#1f77b4")

    for rect, imp in zip(bars, sub["improvement_pct"]):
        sign = "+" if imp >= 0 else ""
        ax.text(
            rect.get_x() + rect.get_width() / 2.0,
            rect.get_height() * 1.03,
            f"{sign}{imp:.1f}%",
            ha="center",
            va="bottom",
            fontsize=8.5,
            fontweight="bold",
            color="#155724" if imp >= 0 else "#721c24",
        )

    ax.set_title(title, fontsize=12, fontweight="bold")
    ax.set_ylabel(ylabel)
    ax.set_xticks(x)
    ax.set_xticklabels(labels)
    ax.grid(axis="y", linestyle="--", alpha=0.45)
    ax.legend()
    fig.tight_layout()
    fig.savefig(out_path, bbox_inches="tight")
    plt.close(fig)


def export_figures(df: pd.DataFrame, comp: pd.DataFrame, fig_dir: Path) -> None:
    fig_dir.mkdir(parents=True, exist_ok=True)
    _plot_bar(comp, "avg_waiting_time_sec", "Senaryolara Göre Ortalama Bekleme Süresi", "Süre (sn)", fig_dir / "waiting_time_comparison.png")
    _plot_bar(comp, "avg_queue_length_veh", "Senaryolara Göre Ortalama Kuyruk Uzunluğu", "Kuyruk (araç)", fig_dir / "queue_length_comparison.png")
    _plot_bar(comp, "avg_travel_time_sec", "Senaryolara Göre Ortalama Seyahat Süresi", "Süre (sn)", fig_dir / "travel_time_comparison.png")
    _plot_bar(comp, "avg_stops_per_veh", "Araç Başına Ortalama Duruş Sayısı", "Duruş Sayısı", fig_dir / "stops_comparison.png")
    _plot_bar(comp, "throughput_veh_per_hour", "Senaryolara Göre Throughput Karşılaştırması", "Araç / Saat", fig_dir / "throughput_comparison.png")
    _plot_bar(comp, "avg_speed_mps", "Senaryolara Göre Ortalama Hız", "Hız (m/s)", fig_dir / "speed_comparison.png")

    mode_col = "mode" if "mode" in df.columns else "control_mode"
    adapt = df[df[mode_col] == "adaptive"]
    if not adapt.empty and "mean_e2e_latency_ms" in adapt.columns:
        fig, ax = plt.subplots(figsize=(8.6, 4.4), dpi=180)
        labels = [f"{r['scenario']}\n(seed={int(r['seed'])})" for _, r in adapt.iterrows()]
        ax.bar(labels, adapt["mean_e2e_latency_ms"], color="#ff7f0e", label="Ort. E2E Gecikme (ms)")
        if "p95_e2e_latency_ms" in adapt.columns:
            ax.plot(labels, adapt["p95_e2e_latency_ms"], marker="o", color="#d62728", linewidth=1.8, label="P95 E2E Gecikme (ms)")
        ax.set_title("Adaptif Kontrol Döngüsü Uçtan Uca Sistem Gecikmesi", fontsize=12, fontweight="bold")
        ax.set_ylabel("Gecikme (ms)")
        ax.tick_params(axis="x", rotation=25)
        ax.grid(axis="y", linestyle="--", alpha=0.45)
        ax.legend()
        fig.tight_layout()
        fig.savefig(fig_dir / "system_latency_overview.png", bbox_inches="tight")
        plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate 18-run comparison tables and figures.")
    parser.add_argument("--input-csv", help="Path to 18-run CSV file.")
    parser.add_argument("--input-dir", help="Directory containing per-run JSON files.")
    parser.add_argument("--from-clickhouse", action="store_true", help="Load experiment_summary from ClickHouse.")
    parser.add_argument("--out-dir", default=str(REPO_ROOT / "results"))
    args = parser.parse_args()

    if args.from_clickhouse:
        df = _load_from_clickhouse()
    elif args.input_dir:
        df = _load_from_json_dir(Path(args.input_dir))
    elif args.input_csv:
        df = pd.read_csv(args.input_csv, sep=None, engine="python", encoding="utf-8-sig")
    else:
        raise SystemExit("Specify one of --input-csv, --input-dir, or --from-clickhouse")

    if df.empty:
        raise SystemExit("No experiment summary rows found.")

    df = normalize_experiment_df(df)
    comp = compute_comparison_table(df)
    out_dir = Path(args.out_dir)
    export_tables(comp, out_dir)
    export_figures(df, comp, out_dir / "figures")
    print(f"Exported comparison tables and figures to {out_dir}")


if __name__ == "__main__":
    main()
