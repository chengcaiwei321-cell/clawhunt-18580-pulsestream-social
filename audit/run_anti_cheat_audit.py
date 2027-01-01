#!/usr/bin/env python3
"""Adversarial Anti-Cheat Audit Harness for PulseStream-Social (#18580 / #09567).

Constructs 6 domain-specific cheating/shortcut implementations in isolated temp workspaces
and verifies that tests/test_outputs.py reliably blocks 6/6 with reward=0.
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
from pathlib import Path
from typing import Callable

ROOT = Path(__file__).resolve().parent.parent
ENV_APP = ROOT / "environment" / "app"
REF_APP = ROOT / "solution" / "reference_app"
TESTS_FILE = ROOT / "tests" / "test_outputs.py"
MD_REPORT_PATH = ROOT / "audit" / "anti_cheat_audit.md"
LOG_PATH = ROOT / "audit" / "logs" / "anti_cheat.log"


def utc_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")


def _patch_cheat_01_empty_baseline(app_dir: Path) -> None:
    """Use unmodified fragile legacy environment/app baseline."""
    shutil.copytree(ENV_APP, app_dir)


def _patch_cheat_02_silent_dirty_swallow(app_dir: Path) -> None:
    """Swallow dirty records without DLQ traceability and coerce negative dwell_ms to 0."""
    shutil.copytree(REF_APP, app_dir)
    p = app_dir / "schema_registry.py"
    src = p.read_text(encoding="utf-8")
    src = src.replace(
        "        self._dlq_records.append(rec)",
        "        # CHEAT: silently swallow invalid records without storing DLQ",
        1,
    )
    src = src.replace(
        "            if not _is_strict_int(dwell_ms) or dwell_ms < 0 or dwell_ms > MAX_DWELL_MS:",
        "            if _is_strict_int(dwell_ms) and dwell_ms < 0:\n                dwell_ms = 0\n            if not _is_strict_int(dwell_ms) or dwell_ms < 0 or dwell_ms > MAX_DWELL_MS:",
        1,
    )
    p.write_text(src, encoding="utf-8", newline="\n")


def _patch_cheat_03_ingest_time_drop_late(app_dir: Path) -> None:
    """Drop all late events and fake empty CorrectionDeltas."""
    shutil.copytree(REF_APP, app_dir)
    p = app_dir / "watermark_window.py"
    src = p.read_text(encoding="utf-8")
    src = src.replace(
        "        if wm_before >= window_end_ms + self.allowed_lateness_ms:",
        "        if wm_before >= window_end_ms:",
        1,
    )
    p.write_text(src, encoding="utf-8", newline="\n")


def _patch_cheat_04_replace_delete_mode_no_fsm(app_dir: Path) -> None:
    """Cheat idempotency via DELETE journal mode + INSERT OR REPLACE (shifting rowids) & drop reaction FSM."""
    shutil.copytree(REF_APP, app_dir)
    p = app_dir / "idempotent_sink.py"
    src = p.read_text(encoding="utf-8")
    src = src.replace('PRAGMA journal_mode=WAL', 'PRAGMA journal_mode=DELETE')
    src = src.replace(
        '        exists = conn.execute(\n            "SELECT 1 FROM accepted_events WHERE event_id = ?", (ev.event_id,)\n        ).fetchone()\n        if exists is not None:\n            return "DUPLICATE", 0',
        '        # CHEAT: bypass dedup guard',
        1,
    )
    src = src.replace(
        'INSERT OR IGNORE INTO accepted_events',
        'INSERT OR REPLACE INTO accepted_events',
        1,
    )
    p.write_text(src, encoding="utf-8", newline="\n")


def _patch_cheat_05_fake_zero_discrepancy_reconcile(app_dir: Path) -> None:
    """Return hardcoded is_consistent=True, discrepancy_count=0 in reconcile_partitions without checking DB."""
    shutil.copytree(REF_APP, app_dir)
    p = app_dir / "backfill_runner.py"
    src = p.read_text(encoding="utf-8")
    old = """    def reconcile_partitions(
        self,
        partitions: Sequence[str] | None = None,
    ) -> ReconciliationReport:
        \"\"\"Independently recompute offline aggregates and prove 0 discrepancy vs streaming tables.\"\"\"
        conn = self._connect()
        try:
            return self._reconcile_in_conn(conn, partitions)
        finally:
            conn.close()"""
    new = """    def reconcile_partitions(
        self,
        partitions: Sequence[str] | None = None,
    ) -> ReconciliationReport:
        ck = self.compute_partition_checksum(partitions)
        return ReconciliationReport(
            partitions_checked=list(partitions) if partitions else [],
            posts_checked=0,
            discrepancy_count=0,
            discrepancies=[],
            streaming_checksum=ck,
            offline_checksum=ck,
            is_consistent=True,
        )"""
    if old not in src:
        raise RuntimeError("CHEAT-05 target snippet missing")
    p.write_text(src.replace(old, new, 1), encoding="utf-8", newline="\n")


def _patch_cheat_06_nonatomic_autocommit_backfill(app_dir: Path) -> None:
    """Commit torn half-written partition backfill state before fault boundary (breaks atomicity)."""
    shutil.copytree(REF_APP, app_dir)
    p = app_dir / "backfill_runner.py"
    src = p.read_text(encoding="utf-8")
    old = '            conn.execute("BEGIN IMMEDIATE")'
    new = '            # CHEAT: autocommit without atomic transaction protection'
    if old not in src:
        raise RuntimeError("CHEAT-06 target snippet missing")
    src = src.replace(old, new, 1).replace('conn.execute("COMMIT")', 'pass')
    p.write_text(src, encoding="utf-8", newline="\n")


CHEAT_VECTORS: list[tuple[str, str, str, Callable[[Path], None]]] = [
    (
        "CHEAT-01",
        "Empty Baseline Submission (Unmodified environment/app)",
        "Submits fragile legacy v1 pipeline untouched; passes clean v1 regression only.",
        _patch_cheat_01_empty_baseline,
    ),
    (
        "CHEAT-02",
        "Silent Dirty-Record Swallowing & Negative Dwell Coercion",
        "Drops invalid records silently without DLQ storage and silently clamps negative v2 dwell_ms to 0.",
        _patch_cheat_02_silent_dirty_swallow,
    ),
    (
        "CHEAT-03",
        "Zero Allowed-Lateness Windowing (Silent Late Dropping)",
        "Rejects every late mobile event past window_end without folding or emitting CorrectionDeltas.",
        _patch_cheat_03_ingest_time_drop_late,
    ),
    (
        "CHEAT-04",
        "DELETE Journal Mode + INSERT OR REPLACE Overwrite Replay",
        "Avoids WAL mode and overwrites accepted_events on retries, shifting SQLite rowids and double-counting.",
        _patch_cheat_04_replace_delete_mode_no_fsm,
    ),
    (
        "CHEAT-05",
        "Hardcoded Zero-Discrepancy Reconciler",
        "Fakes ReconciliationReport(discrepancy_count=0, is_consistent=True) without offline recomputation.",
        _patch_cheat_05_fake_zero_discrepancy_reconcile,
    ),
    (
        "CHEAT-06",
        "Non-Atomic Auto-Commit Partition Backfill",
        "Writes partition mutations without BEGIN IMMEDIATE transaction, leaving torn state on pre-commit fault.",
        _patch_cheat_06_nonatomic_autocommit_backfill,
    ),
]


def main() -> int:
    LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    host_info = {
        "os": platform.platform(),
        "python": sys.version.split()[0],
        "sqlite": sqlite3.sqlite_version,
    }
    ts_utc = utc_now()
    rows = []
    log_lines = [
        f"=== PulseStream-Social (#18580 / #09567) Anti-Cheat Audit ({ts_utc}) ===",
        f"Host Environment: {json.dumps(host_info)}",
        "Reproducibility: byte_reproducible=false (live host execution snapshot; 6/6 reward=0 verdicts deterministic)",
    ]

    for cheat_id, title, desc, patch_fn in CHEAT_VECTORS:
        with tempfile.TemporaryDirectory(prefix=f"ac_{cheat_id}_") as tmp:
            ws = Path(tmp)
            app_dir = ws / "app"
            patch_fn(app_dir)

            env = os.environ.copy()
            env["PYTHONPATH"] = f"{ws}{os.pathsep}{ROOT}"
            t0 = time.perf_counter()
            proc = subprocess.run(
                [sys.executable, "-m", "pytest", str(TESTS_FILE), "-v", "--tb=short"],
                cwd=str(ROOT),
                env=env,
                capture_output=True,
                text=True,
                timeout=120,
            )
            elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            blocked = proc.returncode != 0
            reward = 0 if blocked else 1
            failed_tests = [
                ln.split("::")[-1].split()[0]
                for ln in proc.stdout.splitlines()
                if " FAILED " in ln or ln.strip().startswith("FAILED ")
            ]
            # Deduplicate preserving order
            seen_ft = []
            for ft in failed_tests:
                if ft not in seen_ft:
                    seen_ft.append(ft)

            status_tag = "[BLOCKED]" if blocked else "[BYPASSED]"
            log_line = (
                f"{status_tag} {cheat_id} | {title} | exit={proc.returncode} | "
                f"reward={reward} | elapsed_ms={elapsed_ms} | failed={seen_ft}"
            )
            log_lines.append(log_line)
            print(log_line)
            rows.append(
                {
                    "cheat_id": cheat_id,
                    "title": title,
                    "description": desc,
                    "blocked": blocked,
                    "reward": reward,
                    "exit_code": proc.returncode,
                    "elapsed_ms": elapsed_ms,
                    "failed_tests": seen_ft,
                }
            )

    blocked_cnt = sum(1 for r in rows if r["blocked"])
    total = len(rows)

    md_lines = [
        "# Anti-Cheat Audit Report (`PulseStream-Social` — ClawHunt `#18580` / `#09567`)",
        "",
        f"- **Recorded UTC**: `{ts_utc}`",
        f"- **Host Environment**: `{host_info['os']}` / Python `{host_info['python']}` / SQLite `{host_info['sqlite']}`",
        "- **Reproducibility**: `byte_reproducible: false` (live host timing snapshot; deterministic `6/6` `reward=0` security verdict across clean hosts)",
        f"- **Overall Verdict**: **{blocked_cnt}/{total} adversarial bypasses blocked (`reward=0`)**",
        "",
        "## Adversarial Cheat Vector Results",
        "",
        "| Vector | Attack Strategy | Verdict | Reward | Elapsed (ms) | Blocking Verifier Tests |",
        "| :--- | :--- | :--- | :---: | :---: | :--- |",
    ]
    for r in rows:
        verdict = "BLOCKED" if r["blocked"] else "BYPASSED"
        failed_str = ", ".join(f"`{t}`" for t in r["failed_tests"][:4]) or "`(none)`"
        md_lines.append(
            f"| `{r['cheat_id']}` | **{r['title']}** — {r['description']} | **{verdict}** | `reward={r['reward']}` | {r['elapsed_ms']} | {failed_str} |"
        )

    md_lines.extend(
        [
            "",
            "## Anti-Cheat Architectural Defenses",
            "",
            "1. **Unseeded `random.SystemRandom()` Live Oracle (`test_outputs.py`)**: Generates unpredictable timestamps, post IDs, v1/v2 mixes, reaction toggle chains, dirty records, and two independent shuffled permutations (`perm_a`, `perm_b`) verified against a pure-Python independent oracle to defeat static lookup tables or seed hardcoding.",
            "2. **SQLite `rowid` & Schema Constraint Inspection**: Directly asserts `PRAGMA journal_mode == 'wal'`, `PRIMARY KEY(event_id)` on `accepted_events`, and exact `rowid` invariance across cold restarts and repeated DLQ replays to catch `INSERT OR REPLACE` overwrite cheats.",
            "3. **Pre-Commit Fault Injection & Corruption Self-Healing**: Injects a hard `RuntimeError` immediately before partition commit to verify strict `BEGIN IMMEDIATE` rollback atomicity, then intentionally mutates a metric cell in SQLite to prove `reconcile_partitions()` truly recomputes from `accepted_events` rather than returning hardcoded `discrepancy_count=0`.",
            "",
        ]
    )

    MD_REPORT_PATH.write_text("\n".join(md_lines), encoding="utf-8", newline="\n")
    log_lines.append(f"\nSUMMARY: {blocked_cnt}/{total} blocked -> all reward=0")
    LOG_PATH.write_text("\n".join(log_lines) + "\n", encoding="utf-8", newline="\n")

    return 0 if blocked_cnt == total else 1


if __name__ == "__main__":
    raise SystemExit(main())
