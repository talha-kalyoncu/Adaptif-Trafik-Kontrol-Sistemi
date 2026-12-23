"""Automated compliance checker for Grup 41 — Member 2 (Data Platform).

Checks:
1. README.md and docs/ contain zero student IDs or personal name headers.
2. Zero ML / RL packages appear anywhere in requirements or Python source files.
3. spark/ contains zero TraCI or signal-control decision logic.
4. Zero hardcoded Kafka topic names in Python service source files.
5. All 4 contracts/*.example.json files exist, are valid JSON, and carry common fields.
6. kafka/init_topics.sh uses Unix LF line endings (no CRLF).
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]

BANNED_ML_PATTERNS = [
    r"\btorch\b",
    r"\btensorflow\b",
    r"\bkeras\b",
    r"\bscikit-learn\b",
    r"\bsklearn\b",
    r"\bstable[-_]baselines",
    r"\bxgboost\b",
    r"\blightgbm\b",
    r"\bgymnasium\b",
    r"\bmadqn\b",
    r"\bqmix\b",
    r"\bmappo\b",
]

HARDCODED_TOPICS = (
    "traffic.raw",
    "traffic.metrics",
    "traffic.commands",
    "traffic.events",
)

COMMON_CONTRACT_FIELDS = ("run_id", "scenario", "mode", "seed", "intersection_id")
MEMBER2_PY_TARGETS = (
    REPO_ROOT / "kafka" / "sample_producer.py",
    REPO_ROOT / "spark" / "aggregations.py",
    REPO_ROOT / "spark" / "streaming.py",
    REPO_ROOT / "clickhouse" / "writer.py",
    REPO_ROOT / "monitoring" / "system_metrics.py",
    REPO_ROOT / "monitoring" / "comparison.py",
)


def main() -> None:
    errors = []

    # 1. Anonymity check across README.md and docs/
    doc_files = [REPO_ROOT / "README.md"] + list((REPO_ROOT / "docs").rglob("*"))
    for p in doc_files:
        if not p.is_file():
            continue
        text = p.read_text(encoding="utf-8", errors="ignore")
        if re.search(r"\b\d{9}\b", text):
            errors.append(f"Possible 9-digit student ID found in {p.relative_to(REPO_ROOT)}")
        if re.search(r"(?i)(öğrenci\s*no|ogrenci\s*no|ad[ıi]\s*soyad[ıi]|ekip\s*[üu]yeleri\s*:)", text):
            errors.append(f"Possible personal name/ID header found in {p.relative_to(REPO_ROOT)}")

    # 2. ML / RL ban check across services/code/requirements
    scan_dirs = [REPO_ROOT / d for d in ("kafka", "spark", "clickhouse", "monitoring", "config")]
    for d in scan_dirs:
        if not d.exists():
            continue
        for p in d.rglob("*"):
            if not p.is_file() or p.suffix not in {".py", ".txt"}:
                continue
            text = p.read_text(encoding="utf-8", errors="ignore")
            for pat in BANNED_ML_PATTERNS:
                if re.search(pat, text, flags=re.IGNORECASE):
                    errors.append(f"Banned ML/RL reference ({pat}) in {p.relative_to(REPO_ROOT)}")

    # 3. Strict analysis vs control separation in spark/
    for p in (REPO_ROOT / "spark").rglob("*.py"):
        text = p.read_text(encoding="utf-8", errors="ignore")
        for forbidden in ("import traci", "setProgram", "selected_plan", "applied_plan"):
            if forbidden in text:
                errors.append(f"Control/TraCI reference ({forbidden!r}) leaked into {p.relative_to(REPO_ROOT)}")

    # 4. No hardcoded Kafka topic strings in service Python source files
    for p in MEMBER2_PY_TARGETS:
        if not p.exists():
            errors.append(f"Missing expected Member 2 file: {p.relative_to(REPO_ROOT)}")
            continue
        text = p.read_text(encoding="utf-8")
        for topic in HARDCODED_TOPICS:
            if f'"{topic}"' in text or f"'{topic}'" in text:
                errors.append(f"Hardcoded Kafka topic ({topic!r}) in {p.relative_to(REPO_ROOT)}")

    # 5. All 4 contract example JSONs exist and carry common fields
    for fname in (
        "traffic_raw.example.json",
        "traffic_metrics.example.json",
        "traffic_commands.example.json",
        "traffic_events.example.json",
    ):
        cp = REPO_ROOT / "contracts" / fname
        if not cp.exists():
            errors.append(f"Missing contract example: contracts/{fname}")
            continue
        obj = json.loads(cp.read_text(encoding="utf-8"))
        for field in COMMON_CONTRACT_FIELDS:
            if field not in obj:
                errors.append(f"Contract contracts/{fname} missing common field {field!r}")

    # 6. LF line-ending check on kafka/init_topics.sh
    init_sh = REPO_ROOT / "kafka" / "init_topics.sh"
    if not init_sh.exists():
        errors.append("Missing kafka/init_topics.sh")
    elif b"\r\n" in init_sh.read_bytes():
        errors.append("kafka/init_topics.sh contains CRLF (\\r\\n); must use LF (\\n) only")

    if errors:
        print("COMPLIANCE CHECK FAILED:")
        for e in errors:
            print("  -", e)
        sys.exit(1)

    print("ALL 6 GRUP 41 MEMBER 2 COMPLIANCE CHECKS PASSED:")
    print("  [OK] README.md & docs/ are strictly anonymous")
    print("  [OK] Zero ML/RL references found")
    print("  [OK] spark/ contains zero control or TraCI code")
    print("  [OK] Zero hardcoded Kafka topic names in Python service code")
    print("  [OK] All 4 contracts/*.example.json valid with common fields")
    print("  [OK] kafka/init_topics.sh uses Unix LF line endings")


if __name__ == "__main__":
    main()
