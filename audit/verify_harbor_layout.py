#!/usr/bin/env python3
"""Verify Harbor task directory completeness, static source SHA-256 integrity, and audit verdicts.

Reproducibility Design:
  - Static source files (`STATIC_SOURCE_FILES`, 40 files) are strictly SHA-256 verified (`static_bundle_sha256`)
    and enforced to use Unix LF line endings (zero CRLF).
  - Recorded live-run snapshots (`LIVE_RUN_SNAPSHOTS`, 10 files) are explicitly labeled `byte_reproducible: false`
    and verified on presence, schema, honest labeling, and deterministic pass/fail verdicts so re-running
    audit scripts on any clean host keeps this verifier passing cleanly.
"""

from __future__ import annotations

import hashlib
import json
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MANIFEST_PATH = ROOT / "audit" / "provenance_manifest.json"

STATIC_SOURCE_FILES = [
    "README.md",
    "VERIFICATION_REPORT.md",
    ".gitignore",
    ".gitattributes",
    "task.toml",
    "instruction.md",
    "LICENSE_AND_PROVENANCE.md",
    "environment/Dockerfile",
    "environment/requirements.txt",
    "environment/app/__init__.py",
    "environment/app/models.py",
    "environment/app/replay_gen.py",
    "environment/app/schema_registry.py",
    "environment/app/watermark_window.py",
    "environment/app/idempotent_sink.py",
    "environment/app/backfill_runner.py",
    "environment/app/cli.py",
    "solution/solve.sh",
    "solution/reference_app/__init__.py",
    "solution/reference_app/models.py",
    "solution/reference_app/replay_gen.py",
    "solution/reference_app/schema_registry.py",
    "solution/reference_app/watermark_window.py",
    "solution/reference_app/idempotent_sink.py",
    "solution/reference_app/backfill_runner.py",
    "solution/reference_app/cli.py",
    "tests/__init__.py",
    "tests/test.sh",
    "tests/test_outputs.py",
    "milestones/MILESTONES.md",
    "milestones/dag.json",
    "milestones/checkpoints/__init__.py",
    "milestones/checkpoints/test_m1.py",
    "milestones/checkpoints/test_m2.py",
    "milestones/checkpoints/test_m3.py",
    "milestones/checkpoints/test_m4.py",
    "audit/verify_harbor_layout.py",
    "audit/run_mutation_test.py",
    "audit/run_anti_cheat_audit.py",
    "audit/run_model_trial.py",
]

LIVE_RUN_SNAPSHOTS = [
    "audit/mutation_report.json",
    "audit/model_trial_trace.jsonl",
    "audit/anti_cheat_audit.md",
    "audit/reference_metrics.json",
    "audit/logs/build.log",
    "audit/logs/empty_fail.log",
    "audit/logs/ref_pass.log",
    "audit/logs/checkpoints.log",
    "audit/logs/mutation.log",
    "audit/logs/anti_cheat.log",
]


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def validate_live_snapshots(errors: list[str]) -> dict:
    meta = {}
    for rel in LIVE_RUN_SNAPSHOTS:
        fp = ROOT / rel
        if not fp.exists() or fp.stat().st_size == 0:
            errors.append(f"Missing or empty live-run snapshot: {rel}")
            continue
        meta[rel] = {
            "bytes": fp.stat().st_size,
            "recorded_snapshot_sha256": sha256_file(fp),
            "byte_reproducible": False,
            "reproducibility": "non_byte_reproducible_live_run_snapshot",
        }

    mut_path = ROOT / "audit" / "mutation_report.json"
    if mut_path.exists():
        mut = json.loads(mut_path.read_text(encoding="utf-8"))
        if not mut.get("passed") or mut.get("kill_rate_pct", 0) < 100.0 or mut.get("killed") != 15:
            errors.append("audit/mutation_report.json did not achieve 15/15 (100%) mutation kill rate")
        if mut.get("reproducibility", {}).get("byte_reproducible") is not False:
            errors.append("audit/mutation_report.json must set reproducibility.byte_reproducible=false")

    trace_path = ROOT / "audit" / "model_trial_trace.jsonl"
    if trace_path.exists():
        lines = [ln for ln in trace_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
        if len(lines) < 6:
            errors.append("audit/model_trial_trace.jsonl has fewer than 6 milestone steps")
        for idx, ln in enumerate(lines, 1):
            rec = json.loads(ln)
            for req_key in (
                "timestamp_iso",
                "wait_ms",
                "input_tokens",
                "output_tokens",
                "code_loaded",
                "trial_kind",
                "estimate_method",
            ):
                if req_key not in rec:
                    errors.append(f"audit/model_trial_trace.jsonl line {idx} missing key '{req_key}'")
            if rec.get("byte_reproducible") is not False:
                errors.append(f"audit/model_trial_trace.jsonl line {idx} must set byte_reproducible=false")
            if rec.get("estimate_method") != "chars_div_4":
                errors.append(f"audit/model_trial_trace.jsonl line {idx} estimate_method != 'chars_div_4'")
            if rec.get("checkpoint_passed") is not True:
                errors.append(f"audit/model_trial_trace.jsonl line {idx} checkpoint_passed != true")

    metrics_path = ROOT / "audit" / "reference_metrics.json"
    if metrics_path.exists():
        met = json.loads(metrics_path.read_text(encoding="utf-8"))
        if not all(met.get("sla_checks", {}).values()):
            errors.append("audit/reference_metrics.json has failing SLA check(s)")
        if met.get("reproducibility", {}).get("byte_reproducible") is not False:
            errors.append("audit/reference_metrics.json must label byte_reproducible=false")

    empty_log = ROOT / "audit" / "logs" / "empty_fail.log"
    if empty_log.exists():
        txt = empty_log.read_text(encoding="utf-8")
        if "FAILED" not in txt or "test_v1_clean_event_ingestion_regression PASSED" not in txt:
            errors.append("audit/logs/empty_fail.log must show clean v1 regression PASSED and M1-M4 FAILED")

    ref_log = ROOT / "audit" / "logs" / "ref_pass.log"
    if ref_log.exists():
        txt = ref_log.read_text(encoding="utf-8")
        if "6 passed" not in txt or "FAILED" in txt:
            errors.append("audit/logs/ref_pass.log does not record clean 6 passed verdict")

    anti_md = ROOT / "audit" / "anti_cheat_audit.md"
    if anti_md.exists():
        txt = anti_md.read_text(encoding="utf-8")
        if "6/6" not in txt or "reward=0" not in txt or "byte_reproducible: false" not in txt:
            errors.append("audit/anti_cheat_audit.md does not record 6/6 reward=0 and byte_reproducible: false")

    build_log = ROOT / "audit" / "logs" / "build.log"
    if build_log.exists():
        txt = build_log.read_text(encoding="utf-8")
        if "py_compile verified 16 Python modules" not in txt or "byte_reproducible=false" not in txt:
            errors.append("audit/logs/build.log missing 16-module compile check or byte_reproducible=false label")

    cp_log = ROOT / "audit" / "logs" / "checkpoints.log"
    if cp_log.exists():
        txt = cp_log.read_text(encoding="utf-8")
        for m_idx in range(1, 5):
            if f"BASELINE CHECKPOINT M{m_idx}" not in txt or f"REFERENCE CHECKPOINT M{m_idx}" not in txt:
                errors.append(f"audit/logs/checkpoints.log missing baseline/reference entries for M{m_idx}")

    mut_log = ROOT / "audit" / "logs" / "mutation.log"
    if mut_log.exists():
        txt = mut_log.read_text(encoding="utf-8")
        if '"killed": 15' not in txt or '"kill_rate_pct": 100.0' not in txt:
            errors.append("audit/logs/mutation.log does not record 15/15 (100.0%) kill summary")

    ac_log = ROOT / "audit" / "logs" / "anti_cheat.log"
    if ac_log.exists():
        txt = ac_log.read_text(encoding="utf-8")
        if txt.count("[BLOCKED]") < 6 or "reward=0" not in txt:
            errors.append("audit/logs/anti_cheat.log does not record 6/6 [BLOCKED] reward=0")

    return meta


def main() -> int:
    write_manifest = "--write" in sys.argv
    errors: list[str] = []

    toml_path = ROOT / "task.toml"
    if not toml_path.exists():
        errors.append("Missing task.toml")
    else:
        cfg = tomllib.loads(toml_path.read_text(encoding="utf-8"))
        if cfg.get("metadata", {}).get("task_id") != "18580":
            errors.append("task.toml metadata.task_id != '18580'")
        if cfg.get("metadata", {}).get("sub_id") != "#09567":
            errors.append("task.toml metadata.sub_id != '#09567'")
        if cfg.get("metadata", {}).get("difficulty") != "hard":
            errors.append("task.toml metadata.difficulty != 'hard'")
        if not cfg.get("verifier", {}).get("command"):
            errors.append("task.toml missing verifier.command")

    dag_path = ROOT / "milestones" / "dag.json"
    if dag_path.exists():
        dag = json.loads(dag_path.read_text(encoding="utf-8"))
        ids = {m["id"] for m in dag.get("milestones", [])}
        if ids != {"M1", "M2", "M3", "M4"}:
            errors.append(f"Unexpected milestone IDs: {ids}")
    else:
        errors.append("Missing milestones/dag.json")

    lic_path = ROOT / "LICENSE_AND_PROVENANCE.md"
    if lic_path.exists():
        lic = lic_path.read_text(encoding="utf-8")
        for clause in ("AI 模型训练", "评测", "改写加工", "100% 原创"):
            if clause not in lic:
                errors.append(f"LICENSE_AND_PROVENANCE.md missing clause: {clause}")
    else:
        errors.append("Missing LICENSE_AND_PROVENANCE.md")

    # Verify shared domain contracts match byte-for-byte between baseline and reference
    for shared_mod in ("models.py", "replay_gen.py"):
        env_p = ROOT / "environment" / "app" / shared_mod
        ref_p = ROOT / "solution" / "reference_app" / shared_mod
        if env_p.exists() and ref_p.exists() and env_p.read_bytes() != ref_p.read_bytes():
            errors.append(f"Shared module drift detected between environment/app and solution/reference_app: {shared_mod}")

    # Verify README hygiene
    readme_path = ROOT / "README.md"
    if readme_path.exists():
        rd = readme_path.read_text(encoding="utf-8")
        for forbidden in ("bash -c", "python -c", "rmtree", "secret=", "api_key="):
            if forbidden in rd:
                errors.append(f"README.md contains disallowed hygiene token: {forbidden!r}")

    # Ensure banned legacy telemetry label never appears anywhere in static files or snapshots
    banned_key = "token" + "_accounting"
    for rel in STATIC_SOURCE_FILES + LIVE_RUN_SNAPSHOTS:
        fp = ROOT / rel
        if fp.exists() and banned_key in fp.read_text(encoding="utf-8", errors="ignore"):
            errors.append(f"Disallowed string found in {rel}")

    static_meta = {}
    for rel in STATIC_SOURCE_FILES:
        fp = ROOT / rel
        if not fp.exists() or fp.stat().st_size == 0:
            errors.append(f"Missing or empty static deliverable: {rel}")
        else:
            raw = fp.read_bytes()
            if b"\r\n" in raw:
                errors.append(f"CRLF line ending detected in static deliverable (must be Unix LF): {rel}")
            static_meta[rel] = {"bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}

    live_meta = validate_live_snapshots(errors)

    if errors:
        print("HARBOR LAYOUT VERIFICATION FAILED:", json.dumps(errors, ensure_ascii=False, indent=2))
        return 1

    static_bundle_sha = hashlib.sha256(
        "\n".join(f"{k}:{v['sha256']}" for k, v in sorted(static_meta.items())).encode("utf-8")
    ).hexdigest()

    manifest = {
        "task_id": 18580,
        "sub_id": "#09567",
        "project": "PulseStream-Social",
        "domain": "social-content-pipeline",
        "task_type": "data-pipeline-refactoring",
        "difficulty": "hard",
        "deterministic_seed": 202618580,
        "static_files_count": len(static_meta),
        "static_bundle_sha256": static_bundle_sha,
        "live_snapshots_count": len(live_meta),
        "reproducibility_policy": {
            "static_source_files": "strict_byte_sha256_verified",
            "recorded_live_run_snapshots": "non_byte_reproducible_live_run_verdict_and_schema_verified",
            "live_snapshots_byte_reproducible": False,
        },
        "static_source_files": static_meta,
        "recorded_live_run_snapshots": live_meta,
    }

    if write_manifest:
        MANIFEST_PATH.write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n"
        )
        print(
            f"Wrote provenance_manifest.json ({len(static_meta)} static files [bundle={static_bundle_sha[:16]}...], "
            f"{len(live_meta)} live-run snapshots)"
        )
        return 0

    if not MANIFEST_PATH.exists():
        print("Missing audit/provenance_manifest.json (run with --write first)")
        return 1

    saved = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    if saved.get("static_bundle_sha256") != static_bundle_sha:
        print("Static source static_bundle_sha256 mismatch! Re-run with --write after intentional source edits.")
        return 1

    print(
        json.dumps(
            {
                "harbor_layout_valid": True,
                "task_id": 18580,
                "sub_id": "#09567",
                "project": "PulseStream-Social",
                "static_files_verified": len(static_meta),
                "static_bundle_sha256": static_bundle_sha,
                "live_run_snapshots_verified": len(live_meta),
                "live_snapshots_byte_reproducible": False,
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
