#!/usr/bin/env python3
"""Staged End-to-End Engineering Verification & Offline Model Trial Harness for PulseStream-Social (#18580 / #09567).

Reproducibility & Honesty Notice:
  - Pass/fail verdicts, schema DLQ error classification, watermark folding/quarantine boundaries,
    SQLite WAL idempotency (0 rowid shifts), reaction state machine transitions, atomic backfill
    rollback, 0-discrepancy reconciliation checksums, and SLA gates are reproducibly verifiable.
  - Wall-clock timestamps (`timestamp_iso`), `wait_ms`, `elapsed_ms`, throughput (`events_per_sec`),
    and process RSS are LIVE host measurements (`byte_reproducible: false`).
  - `input_tokens` and `output_tokens` are character-length footprint estimates
    (`estimate_method: "chars_div_4"`) for this offline staged harness, not cloud billing telemetry.
"""

from __future__ import annotations

import datetime
import json
import os
import platform
import py_compile
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ENV_APP = ROOT / "environment" / "app"
REF_APP = ROOT / "solution" / "reference_app"
TESTS_FILE = ROOT / "tests" / "test_outputs.py"
LOGS_DIR = ROOT / "audit" / "logs"
TRACE_PATH = ROOT / "audit" / "model_trial_trace.jsonl"
METRICS_PATH = ROOT / "audit" / "reference_metrics.json"


def utc_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")


def host_env_summary() -> dict:
    return {
        "os": platform.platform(),
        "python": sys.version.split()[0],
        "sqlite": sqlite3.sqlite_version,
    }


def est_chars_div_4(text: str) -> int:
    return max(1, len(text) // 4)


def run_pytest(app_parent: Path, target_test: Path) -> tuple[int, float, str]:
    env = os.environ.copy()
    env["PYTHONPATH"] = f"{app_parent}{os.pathsep}{ROOT}"
    rel_target = str(target_test.relative_to(ROOT)).replace("\\", "/")
    t0 = time.perf_counter()
    proc = subprocess.run(
        [sys.executable, "-m", "pytest", rel_target, "-v", "--tb=short"],
        cwd=str(ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=180,
    )
    wait_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    return proc.returncode, wait_ms, proc.stdout + ("\n" + proc.stderr if proc.stderr else "")


def run_cli_benchmark(app_parent: Path, db_path: Path, hours: int = 12, events_per_hour: int = 260) -> dict:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(app_parent)
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "app.cli",
            "benchmark",
            "--db",
            str(db_path),
            "--hours",
            str(hours),
            "--events-per-hour",
            str(events_per_hour),
            "--seed",
            "202618580",
        ],
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        check=True,
    )
    return json.loads(proc.stdout)


def run_environment_build_check() -> str:
    """Verify Dockerfile contract, pinned requirements, and py_compile across all 16 Python app modules."""
    lines = [
        f"=== PulseStream-Social (#18580 / #09567) Environment & Build Precheck ({utc_now()}) ===",
        f"Host Environment: {json.dumps(host_env_summary())}",
        "Reproducibility: byte_reproducible=false (live host build & syntax check snapshot)",
    ]
    docker_bin = shutil.which("docker")
    if docker_bin:
        lines.append(f"Docker binary detected at: {docker_bin}")
    else:
        lines.append(
            "Docker daemon check: docker CLI not present on this Windows host; performing strict static "
            "Dockerfile, context, requirements, and Python 3.12 compilation verification."
        )

    df_path = ROOT / "environment" / "Dockerfile"
    df_text = df_path.read_text(encoding="utf-8")
    assert "FROM python:3.12-slim" in df_text
    assert "COPY requirements.txt /app/requirements.txt" in df_text
    assert "COPY app /app/app" in df_text
    lines.append(f"[OK] Dockerfile validated ({df_path.name}, context=environment/, base=python:3.12-slim)")

    req_path = ROOT / "environment" / "requirements.txt"
    req_lines = [ln.strip() for ln in req_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    lines.append(f"[OK] requirements.txt pinned packages: {req_lines}")

    compiled = 0
    for pkg_dir in (ENV_APP, REF_APP):
        for py_file in sorted(pkg_dir.glob("*.py")):
            py_compile.compile(str(py_file), doraise=True)
            compiled += 1
    lines.append(
        f"[OK] py_compile verified {compiled} Python modules across environment/app/ and solution/reference_app/"
    )
    return "\n".join(lines) + "\n"


def main() -> int:
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    trace_entries = []
    step_num = 0
    host_info = host_env_summary()

    (LOGS_DIR / "build.log").write_text(run_environment_build_check(), encoding="utf-8", newline="\n")

    def log_step(
        milestone: str,
        code_loaded: str,
        action: str,
        wait_ms: float,
        in_est: int,
        out_est: int,
        passed: bool,
        summary: str,
    ) -> None:
        nonlocal step_num
        step_num += 1
        trace_entries.append(
            {
                "step": step_num,
                "timestamp_iso": utc_now(),
                "trial_kind": "live_staged_harness_snapshot",
                "byte_reproducible": False,
                "estimate_method": "chars_div_4",
                "model": "antigravity-offline-staged-trial-harness",
                "host_env": host_info,
                "code_loaded": code_loaded,
                "milestone": milestone,
                "action": action,
                "wait_ms": wait_ms,
                "input_tokens": in_est,
                "output_tokens": out_est,
                "checkpoint_passed": passed,
                "summary": summary,
            }
        )

    instr_est = est_chars_div_4((ROOT / "instruction.md").read_text(encoding="utf-8"))

    with tempfile.TemporaryDirectory(prefix="pulsestream_trial_") as tmp:
        tmp_path = Path(tmp)
        base_work = tmp_path / "baseline_ws"
        shutil.copytree(ENV_APP, base_work / "app")

        # 1. Empty baseline submission (unmodified environment/app)
        code_empty, wait_empty, out_empty = run_pytest(base_work, TESTS_FILE)
        (LOGS_DIR / "empty_fail.log").write_text(
            out_empty.replace("\r\n", "\n"), encoding="utf-8", newline="\n"
        )
        v1_passed_on_baseline = "test_v1_clean_event_ingestion_regression PASSED" in out_empty
        log_step(
            "M0_BASELINE",
            "environment/app",
            "run_verifier_on_unmodified_environment_baseline",
            wait_empty,
            instr_est + est_chars_div_4((ENV_APP / "schema_registry.py").read_text(encoding="utf-8")),
            est_chars_div_4(out_empty[:2000]),
            (code_empty != 0) and v1_passed_on_baseline,
            f"Unmodified environment/app exited {code_empty} (v1 clean ingestion PASS={v1_passed_on_baseline}, M1-M4 & E2E FAIL -> reward=0)",
        )
        if code_empty == 0 or not v1_passed_on_baseline:
            print("ERROR: Baseline did not exhibit expected v1-PASS + M1..M4-FAIL behavior!")
            return 1

        # Verify all 4 milestone checkpoints FAIL on unmodified baseline
        base_cp_logs: list[str] = []
        base_cp_all_failed = True
        for m_idx in range(1, 5):
            cp_file = ROOT / "milestones" / "checkpoints" / f"test_m{m_idx}.py"
            bc, _, bo = run_pytest(base_work, cp_file)
            base_cp_logs.append(
                f"=== BASELINE CHECKPOINT M{m_idx} (environment/app, expected FAIL, exit={bc}) ===\n{bo}"
            )
            if bc == 0:
                base_cp_all_failed = False
        if not base_cp_all_failed:
            print("ERROR: At least one milestone checkpoint unexpectedly passed on empty baseline!")
            return 1

        base_bm = run_cli_benchmark(base_work, tmp_path / "base_bm.db", hours=12, events_per_hour=260)

        # Install reference solution into isolated workspace (mirrors solution/solve.sh)
        ref_work = tmp_path / "reference_ws"
        shutil.copytree(REF_APP, ref_work / "app")

        c1, w1, o1 = run_pytest(ref_work, ROOT / "milestones" / "checkpoints" / "test_m1.py")
        log_step(
            "M1",
            "solution/reference_app",
            "verify_m1_checkpoint_v1_v2_schema_registry_and_dlq_isolation",
            w1,
            instr_est + est_chars_div_4((ENV_APP / "schema_registry.py").read_text(encoding="utf-8")),
            est_chars_div_4((REF_APP / "schema_registry.py").read_text(encoding="utf-8")),
            c1 == 0,
            f"M1 checkpoint exit={c1} (v1 regression + v2 compatibility + 100% traceable DLQ isolation)",
        )

        c2, w2, o2 = run_pytest(ref_work, ROOT / "milestones" / "checkpoints" / "test_m2.py")
        log_step(
            "M2",
            "solution/reference_app",
            "verify_m2_checkpoint_watermark_allowed_lateness_and_deltas",
            w2,
            est_chars_div_4((ENV_APP / "watermark_window.py").read_text(encoding="utf-8")),
            est_chars_div_4((REF_APP / "watermark_window.py").read_text(encoding="utf-8")),
            c2 == 0,
            f"M2 checkpoint exit={c2} (monotonic watermark, 3h late folding, trending correction & LATE_BEYOND_WATERMARK DLQ)",
        )

        c3, w3, o3 = run_pytest(ref_work, ROOT / "milestones" / "checkpoints" / "test_m3.py")
        log_step(
            "M3",
            "solution/reference_app",
            "verify_m3_checkpoint_idempotent_wal_sink_reaction_fsm_and_dlq_replay",
            w3,
            est_chars_div_4((ENV_APP / "idempotent_sink.py").read_text(encoding="utf-8")),
            est_chars_div_4((REF_APP / "idempotent_sink.py").read_text(encoding="utf-8")),
            c3 == 0,
            f"M3 checkpoint exit={c3} (SQLite WAL, PRIMARY KEY(event_id) zero-rowid-shift dedup, reaction FSM & DLQ replay)",
        )

        c4, w4, o4 = run_pytest(ref_work, ROOT / "milestones" / "checkpoints" / "test_m4.py")
        log_step(
            "M4",
            "solution/reference_app",
            "verify_m4_checkpoint_atomic_backfill_reconciliation_and_e2e_sla",
            w4,
            est_chars_div_4((ENV_APP / "backfill_runner.py").read_text(encoding="utf-8"))
            + est_chars_div_4((ENV_APP / "cli.py").read_text(encoding="utf-8")),
            est_chars_div_4((REF_APP / "backfill_runner.py").read_text(encoding="utf-8"))
            + est_chars_div_4((REF_APP / "cli.py").read_text(encoding="utf-8")),
            c4 == 0,
            f"M4 checkpoint exit={c4} (atomic rollback backfill, 0-discrepancy reconciliation, 12h CLI SLA & SystemRandom audit)",
        )

        (LOGS_DIR / "checkpoints.log").write_text(
            "\n".join(
                base_cp_logs
                + [
                    "=== REFERENCE CHECKPOINT M1 (solution/reference_app) ===\n" + o1,
                    "=== REFERENCE CHECKPOINT M2 (solution/reference_app) ===\n" + o2,
                    "=== REFERENCE CHECKPOINT M3 (solution/reference_app) ===\n" + o3,
                    "=== REFERENCE CHECKPOINT M4 (solution/reference_app) ===\n" + o4,
                ]
            ).replace("\r\n", "\n"),
            encoding="utf-8",
            newline="\n",
        )

        c_all, w_all, o_all = run_pytest(ref_work, TESTS_FILE)
        (LOGS_DIR / "ref_pass.log").write_text(
            o_all.replace("\r\n", "\n"), encoding="utf-8", newline="\n"
        )
        log_step(
            "FINAL_VERIFIER",
            "solution/reference_app",
            "run_full_harbor_test_outputs_suite_on_reference",
            w_all,
            est_chars_div_4(TESTS_FILE.read_text(encoding="utf-8")),
            est_chars_div_4(o_all),
            c_all == 0,
            f"Full Harbor verifier on solution/reference_app exit={c_all} -> reward={1 if c_all == 0 else 0}",
        )

        ref_bm = run_cli_benchmark(ref_work, tmp_path / "ref_12h.db", hours=12, events_per_hour=260)

        metrics_out = {
            "task_id": 18580,
            "sub_id": "#09567",
            "project": "PulseStream-Social",
            "recorded_at_utc": utc_now(),
            "reproducibility": {
                "run_type": "live_host_benchmark_snapshot",
                "byte_reproducible": False,
                "verdict_reproducible": True,
                "note": (
                    "Exact elapsed_ms, events_per_sec, and rss_end_mb vary by host hardware; "
                    "0 discrepancies, exact metric checksum, DLQ isolation, late folding, "
                    "duplicate zero-insert replay, SQLite WAL mode, and SLA gates reproduce deterministically."
                ),
                "host_env": host_info,
            },
            "baseline_v1_snapshot": base_bm,
            "reference_v2_12h_benchmark": ref_bm,
            "sla_checks": {
                "hours_eq_12": ref_bm["hours"] == 12,
                "elapsed_lt_5000ms": ref_bm["elapsed_ms"] < 5000.0,
                "events_per_sec_gte_500": ref_bm["events_per_sec"] >= 500.0,
                "rss_end_lt_128mb": ref_bm["rss_end_mb"] < 128.0,
                "journal_mode_wal": ref_bm["journal_mode"] == "wal",
                "replay_zero_new_inserts": ref_bm["replay_accepted_new"] == 0,
                "pre_backfill_zero_discrepancies": ref_bm["pre_backfill_discrepancies"] == 0,
                "post_backfill_zero_discrepancies": ref_bm["post_backfill_discrepancies"] == 0,
                "post_backfill_consistent": ref_bm["post_backfill_consistent"] is True,
                "positive_dlq_malformed": ref_bm["stream_dlq_malformed"] > 0,
                "positive_late_folded": ref_bm["stream_late_folded"] > 0,
                "positive_backfill_late_recovered": ref_bm["backfill_late_recovered"] > 0,
            },
        }
        METRICS_PATH.write_text(
            json.dumps(metrics_out, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
            newline="\n",
        )

    with TRACE_PATH.open("w", encoding="utf-8", newline="\n") as fh:
        for entry in trace_entries:
            fh.write(json.dumps(entry, ensure_ascii=False) + "\n")

    print(
        json.dumps(
            {
                "run_type": "live_staged_harness_snapshot",
                "byte_reproducible": False,
                "empty_baseline_exit": code_empty,
                "v1_regression_passed_on_baseline": v1_passed_on_baseline,
                "baseline_checkpoints_all_failed": base_cp_all_failed,
                "reference_checkpoints_all_passed": all(c == 0 for c in (c1, c2, c3, c4)),
                "final_verifier_exit": c_all,
                "ref_12h_elapsed_ms": ref_bm["elapsed_ms"],
                "ref_12h_events_per_sec": ref_bm["events_per_sec"],
                "ref_12h_rss_mb": ref_bm["rss_end_mb"],
                "ref_12h_post_backfill_discrepancies": ref_bm["post_backfill_discrepancies"],
                "ref_12h_checksum": ref_bm["post_backfill_checksum"],
            },
            indent=2,
        )
    )
    ok = (
        code_empty != 0
        and v1_passed_on_baseline
        and base_cp_all_failed
        and c_all == 0
        and all(c == 0 for c in (c1, c2, c3, c4))
    )
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
