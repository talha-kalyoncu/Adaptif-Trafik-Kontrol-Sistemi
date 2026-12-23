"""Unit tests for ClickHouseWriterProcessor routing and decision_id latency correlation."""

from __future__ import annotations

import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "clickhouse"))

from writer import ClickHouseWriterProcessor


def _make_processor() -> ClickHouseWriterProcessor:
    return ClickHouseWriterProcessor(
        topic_metrics="t.metrics",
        topic_commands="t.commands",
        topic_events="t.events",
        table_metrics="windowed_metrics",
        table_commands="control_commands",
        table_events="applied_events",
    )


def test_routes_metrics_contract() -> None:
    proc = _make_processor()
    raw = (REPO_ROOT / "contracts" / "traffic_metrics.example.json").read_text(encoding="utf-8")
    res = proc.process_message("t.metrics", raw)
    assert res is not None
    tbl, row = res
    assert tbl == "windowed_metrics"
    assert row["intersection_id"] == "K1"
    assert row["queue_length"] == 11.8


def test_correlates_latency_via_decision_id_fallback() -> None:
    proc = _make_processor()
    cmd = json.loads((REPO_ROOT / "contracts" / "traffic_commands.example.json").read_text(encoding="utf-8"))
    evt = json.loads((REPO_ROOT / "contracts" / "traffic_events.example.json").read_text(encoding="utf-8"))
    # Remove source_ts_ms from event to verify writer falls back to cached command timestamp
    evt_without_src = {k: v for k, v in evt.items() if k != "source_ts_ms"}

    tbl_c, row_c = proc.process_message("t.commands", cmd)
    assert tbl_c == "control_commands"
    assert row_c["decision_id"] == cmd["decision_id"]

    tbl_e, row_e = proc.process_message("t.events", evt_without_src)
    assert tbl_e == "applied_events"
    assert row_e["source_ts_ms"] == cmd["source_ts_ms"]
    assert row_e["decided_ts_ms"] == cmd["decided_ts_ms"]
    assert row_e["end_to_end_latency_ms"] == float(evt["applied_ts_ms"] - cmd["source_ts_ms"])
    assert row_e["safe_phase_applied"] == 1


def test_skips_malformed_messages_gracefully() -> None:
    proc = _make_processor()
    assert proc.process_message("t.metrics", b"{invalid") is None
    assert proc.process_message("t.events", json.dumps({"only": "partial"})) is None
    assert proc.malformed_count == 2


def test_accepts_teammate_turkish_commands_and_events() -> None:
    proc = _make_processor()
    cmd_tr = {
        "deney_id": "S2-adaptif_koordineli-42-20261223",
        "pencere_bitis": 120.0,
        "source_ts_ms": 1766480000000,
        "decided_ts_ms": 1766480000450,
        "faz_sureleri": {"K3": [50, 5, 20, 5, 10, 5], "K4": [55, 5, 30, 5]},
    }
    evt_tr = {
        "deney_id": "S2-adaptif_koordineli-42-20261223",
        "simulasyon_zamani": 124.0,
        "kavsak_id": "K3",
        "faz": 0,
        "sure": 50,
        "pencere_bitis": 120.0,
        "applied_ts_ms": 1766480000900,
    }
    tbl_c, row_c = proc.process_message("t.commands", cmd_tr)
    assert tbl_c == "control_commands"
    assert row_c["scenario"] == "S2"
    assert row_c["intersection_id"] == "CORRIDOR"
    assert row_c["selected_plan"] == "COORDINATED_PLAN"

    tbl_e, row_e = proc.process_message("t.events", evt_tr)
    assert tbl_e == "applied_events"
    assert row_e["intersection_id"] == "K3"
    assert row_e["applied_plan"] == "PHASE_0_50s"
    assert row_e["source_ts_ms"] == 1766480000000
    assert row_e["end_to_end_latency_ms"] == 900.0
