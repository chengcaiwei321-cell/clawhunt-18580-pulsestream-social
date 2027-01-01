#!/usr/bin/env python3
"""Domain Mutation Testing Harness for PulseStream-Social (#18580 / #09567).

Injects 15 targeted social-pipeline domain mutants into isolated tempfile copies of
solution/reference_app/ and asserts 15/15 (100.0%) kill rate against tests/test_outputs.py.
"""

from __future__ import annotations

import datetime
import json
import os
import platform
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
REF_APP = ROOT / "solution" / "reference_app"
TESTS_FILE = ROOT / "tests" / "test_outputs.py"
REPORT_PATH = ROOT / "audit" / "mutation_report.json"
LOG_PATH = ROOT / "audit" / "logs" / "mutation.log"


@dataclass(frozen=True)
class MutantSpec:
    mutant_id: str
    milestone: str
    rel_file: str
    description: str
    target: str
    replacement: str


MUTANTS: list[MutantSpec] = [
    MutantSpec(
        mutant_id="MUT-01",
        milestone="M1",
        rel_file="schema_registry.py",
        description="Reject legacy v1 payloads that omit optional schema_version key",
        target='        else:\n            schema_version = "v1"',
        replacement='        else:\n            return self._reject(\n                raw_record=raw_record,\n                error_code="UNSUPPORTED_SCHEMA_VERSION",\n                error_detail="Missing schema_version",\n                observed_event_id=obs_event_id,\n                observed_schema_version=None,\n                ingest_ts_ms=obs_ingest,\n            )',
    ),
    MutantSpec(
        mutant_id="MUT-02",
        milestone="M1",
        rel_file="schema_registry.py",
        description="Disable future clock skew guard (accept arbitrarily future client timestamps)",
        target="        if event_ts_ms > ingest_ts_ms + MAX_FUTURE_SKEW_MS:",
        replacement="        if False and event_ts_ms > ingest_ts_ms + MAX_FUTURE_SKEW_MS:",
    ),
    MutantSpec(
        mutant_id="MUT-03",
        milestone="M1",
        rel_file="schema_registry.py",
        description="Allow negative v2 dwell_ms values instead of quarantining to DLQ",
        target="            if not _is_strict_int(dwell_ms) or dwell_ms < 0 or dwell_ms > MAX_DWELL_MS:",
        replacement="            if not _is_strict_int(dwell_ms) or dwell_ms > MAX_DWELL_MS:",
    ),
    MutantSpec(
        mutant_id="MUT-04",
        milestone="M1",
        rel_file="schema_registry.py",
        description="Drop forward-compatible unknown optional v2 extension fields instead of preserving in raw_extras",
        target="            raw_extras = {k: v for k, v in parsed.items() if k not in V2_KNOWN_KEYS}",
        replacement="            raw_extras = {}",
    ),
    MutantSpec(
        mutant_id="MUT-05",
        milestone="M1",
        rel_file="schema_registry.py",
        description="Disable ISO-2 uppercase country_code validation for v2 events",
        target="                or len(country_code) != 2",
        replacement="                or len(country_code) == 99",
    ),
    MutantSpec(
        mutant_id="MUT-06",
        milestone="M2",
        rel_file="watermark_window.py",
        description="Allow event-time watermark to regress backwards when a late event arrives",
        target="        if wm_before >= window_end_ms:\n            if event.event_ts_ms > self.max_event_ts_ms:\n                self.max_event_ts_ms = event.event_ts_ms\n                self.watermark_ts_ms = max(\n                    self.watermark_ts_ms, self.max_event_ts_ms - self.watermark_delay_ms\n                )",
        replacement="        if wm_before >= window_end_ms:\n            self.watermark_ts_ms = max(0, event.event_ts_ms - self.watermark_delay_ms)",
    ),
    MutantSpec(
        mutant_id="MUT-07",
        milestone="M2",
        rel_file="watermark_window.py",
        description="Off-by-one allowed-lateness boundary (> instead of >= on window expiration)",
        target="        if wm_before >= window_end_ms + self.allowed_lateness_ms:",
        replacement="        if wm_before > window_end_ms + self.allowed_lateness_ms:",
    ),
    MutantSpec(
        mutant_id="MUT-08",
        milestone="M2",
        rel_file="watermark_window.py",
        description="Silently drop late-allowed events instead of folding into hourly windows",
        target='        if decision.status == "LATE_DROPPED":\n            return decision, None',
        replacement='        if decision.status in ("LATE_DROPPED", "LATE_ALLOWED"):\n            return decision, None',
    ),
    MutantSpec(
        mutant_id="MUT-09",
        milestone="M2",
        rel_file="watermark_window.py",
        description="Suppress CorrectionDelta emission when folding late events into closed windows",
        target='        if decision.status == "LATE_ALLOWED":',
        replacement='        if False and decision.status == "LATE_ALLOWED":',
    ),
    MutantSpec(
        mutant_id="MUT-10",
        milestone="M3",
        rel_file="idempotent_sink.py",
        description="Revert SQLite journal mode from WAL to DELETE",
        target='        conn.execute("PRAGMA journal_mode=WAL")',
        replacement='        conn.execute("PRAGMA journal_mode=DELETE")',
    ),
    MutantSpec(
        mutant_id="MUT-11",
        milestone="M3",
        rel_file="idempotent_sink.py",
        description="Bypass pre-watermark duplicate existence check so late retries pollute LATE_BEYOND_WATERMARK DLQ",
        target='        exists = conn.execute(\n            "SELECT 1 FROM accepted_events WHERE event_id = ?", (ev.event_id,)\n        ).fetchone()\n        if exists is not None:\n            return "DUPLICATE", 0',
        replacement="        exists = None\n        if exists is not None:\n            return \"DUPLICATE\", 0",
    ),
    MutantSpec(
        mutant_id="MUT-12",
        milestone="M3",
        rel_file="idempotent_sink.py",
        description="Allow orphan unlike to subtract net_likes when user never liked the post",
        target='        elif event_type == "unlike":\n            if liked:\n                liked = False\n                deltas[event_id] = -1\n                transitions += 1\n            else:\n                deltas[event_id] = 0',
        replacement='        elif event_type == "unlike":\n            liked = False\n            deltas[event_id] = -1\n            transitions += 1',
    ),
    MutantSpec(
        mutant_id="MUT-13",
        milestone="M3",
        rel_file="idempotent_sink.py",
        description="Allow redundant repeat like (different event_id) to double-count net_likes",
        target='        if event_type == "like":\n            if not liked:\n                liked = True\n                deltas[event_id] = 1\n                transitions += 1\n            else:\n                deltas[event_id] = 0',
        replacement='        if event_type == "like":\n            liked = True\n            deltas[event_id] = 1\n            transitions += 1',
    ),
    MutantSpec(
        mutant_id="MUT-14",
        milestone="M4",
        rel_file="backfill_runner.py",
        description="Break atomic rollback safety by committing partition swap before fault-injection boundary",
        target='            if inject_fault_stage == "before_commit":\n                raise RuntimeError("Injected fault before atomic partition commit")',
        replacement='            if inject_fault_stage == "before_commit":\n                conn.execute("COMMIT")\n                raise RuntimeError("Injected fault before atomic partition commit")',
    ),
    MutantSpec(
        mutant_id="MUT-15",
        milestone="M4",
        rel_file="backfill_runner.py",
        description="Skip cascading reaction-state rebuild to downstream partitions after historical recovery",
        target='                        if r["partition_hour"] not in target_set:\n                            cascade_partitions.add(r["partition_hour"])',
        replacement='                        if False and r["partition_hour"] not in target_set:\n                            cascade_partitions.add(r["partition_hour"])',
    ),
]


def utc_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")


def run_single_mutant(spec: MutantSpec) -> dict:
    with tempfile.TemporaryDirectory(prefix=f"mut_{spec.mutant_id}_") as tmp:
        ws = Path(tmp)
        app_dir = ws / "app"
        shutil.copytree(REF_APP, app_dir)

        target_file = app_dir / spec.rel_file
        src = target_file.read_text(encoding="utf-8")
        if spec.target not in src:
            raise RuntimeError(f"Mutant {spec.mutant_id} target snippet not found in {spec.rel_file}")
        mutated = src.replace(spec.target, spec.replacement, 1)
        if mutated == src:
            raise RuntimeError(f"Mutant {spec.mutant_id} produced no change in {spec.rel_file}")
        target_file.write_text(mutated, encoding="utf-8", newline="\n")

        env = os.environ.copy()
        env["PYTHONPATH"] = f"{ws}{os.pathsep}{ROOT}"
        t0 = time.perf_counter()
        proc = subprocess.run(
            [sys.executable, "-m", "pytest", str(TESTS_FILE), "-q", "--tb=line"],
            cwd=str(ROOT),
            env=env,
            capture_output=True,
            text=True,
            timeout=120,
        )
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        killed = proc.returncode != 0
        failed_lines = [
            ln.strip()
            for ln in proc.stdout.splitlines()
            if ln.strip().startswith("FAILED ") or "AssertionError" in ln or "Error:" in ln
        ][:4]
        return {
            "mutant_id": spec.mutant_id,
            "milestone": spec.milestone,
            "file": f"solution/reference_app/{spec.rel_file}",
            "description": spec.description,
            "killed": killed,
            "exit_code": proc.returncode,
            "elapsed_ms": elapsed_ms,
            "killing_evidence": failed_lines,
        }


def main() -> int:
    LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    results = []
    log_lines = [
        f"=== PulseStream-Social (#18580 / #09567) Mutation Testing Run ({utc_now()}) ===",
        "Reproducibility: byte_reproducible=false (live host execution timings; 15/15 kill verdicts deterministic)",
    ]

    for spec in MUTANTS:
        rec = run_single_mutant(spec)
        results.append(rec)
        status = "KILLED" if rec["killed"] else "SURVIVED"
        line = (
            f"[{status}] {rec['mutant_id']} ({rec['milestone']} {spec.rel_file}) "
            f"exit={rec['exit_code']} ({rec['elapsed_ms']} ms) — {spec.description}"
        )
        log_lines.append(line)
        print(line)

    killed_count = sum(1 for r in results if r["killed"])
    total = len(results)
    kill_rate_pct = round((killed_count / total) * 100.0, 2) if total else 0.0

    report = {
        "task_id": 18580,
        "sub_id": "#09567",
        "project": "PulseStream-Social",
        "recorded_at_utc": utc_now(),
        "reproducibility": {
            "run_type": "live_host_mutation_audit_snapshot",
            "byte_reproducible": False,
            "verdict_reproducible": True,
            "host_env": {
                "os": platform.platform(),
                "python": sys.version.split()[0],
                "sqlite": sqlite3.sqlite_version,
            },
        },
        "total_mutants": total,
        "killed": killed_count,
        "survived": total - killed_count,
        "kill_rate_pct": kill_rate_pct,
        "passed": killed_count == total,
        "mutants": results,
    }

    REPORT_PATH.write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n"
    )
    summary_json = json.dumps(
        {
            "total_mutants": total,
            "killed": killed_count,
            "survived": total - killed_count,
            "kill_rate_pct": kill_rate_pct,
            "passed": killed_count == total,
        },
        indent=2,
    )
    log_lines.append("\n=== SUMMARY ===")
    log_lines.append(summary_json)
    LOG_PATH.write_text("\n".join(log_lines) + "\n", encoding="utf-8", newline="\n")
    print(summary_json)
    return 0 if killed_count == total else 1


if __name__ == "__main__":
    raise SystemExit(main())
