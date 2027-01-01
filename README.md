# PulseStream-Social (`#18580` / `#09567`) — Harbor Ultra Long Horizon Benchmark

100% original Harbor benchmark environment for **B4 Data Pipeline Refactoring · Social Content · Hard** (`deterministic_seed = 202618580`).

## Domain & Architecture

**PulseStream-Social** models a high-throughput mobile social engagement streaming and batch backfill pipeline handling `impression`, `like`, `unlike`, `comment`, and `share` events across 40 creators, 120 posts, and 600 mobile users.

The unmodified baseline (`environment/app/`) passes clean, in-order `v1` event ingestion regression, but fails under production realities:
- **M1 (`schema_registry.py`)**: Multi-version `v1` & `v2` engagement schema compatibility (including forward-compatible unknown extension fields in `raw_extras`) + 100% traceable Dead-Letter Queue (DLQ) isolation without unhandled parser crashes.
- **M2 (`watermark_window.py`, depends on M1)**: Monotonic event-time watermark tracking (`watermark_delay_ms = 5m`) with configurable multi-hour `allowed_lateness_ms = 3h` folding late mobile bursts into hourly trending leaderboards, emitting exact `CorrectionDelta`s, and quarantining expired stragglers to `LATE_BEYOND_WATERMARK` DLQ.
- **M3 (`idempotent_sink.py`, depends on M1 + M2)**: Transactional SQLite WAL 7-table exactly-once sink enforcing `PRIMARY KEY(event_id)` (zero duplicate inserts and zero `rowid` shifts across retries, cold restarts, and DLQ replays) plus an order-independent event-time `(user_id, post_id)` reaction state machine resolving out-of-order `unlike`-before-`like`, redundant likes, orphan unlikes, and cross-hour reversals.
- **M4 (`backfill_runner.py` + `cli.py`, depends on M1 + M2 + M3)**: Single-transaction atomic partition-level historical backfill with pre-commit fault rollback safety, strict partition isolation, cross-partition reaction cascade, immutable `backfill_runs` lineage tracking, and stateless offline reconciliation proving **0 discrepancy** against incremental streaming aggregates.

## Repository Layout

```text
task_18580_social_pipeline_harbor/
├── task.toml                       # Harbor task configuration (id=18580, sub_id=#09567, hard)
├── instruction.md                  # Self-contained agent engineering specification
├── README.md                       # Repository guide and clean-host reproduction commands
├── VERIFICATION_REPORT.md          # Complete Criteria 1-6 verification & 3-round review report
├── LICENSE_AND_PROVENANCE.md       # 100% originality & MIT + AI training/eval/adaptation grant
├── environment/
│   ├── Dockerfile                  # python:3.12-slim container (context: environment/)
│   ├── requirements.txt            # Pinned pytest==8.3.4, psutil==6.1.0
│   └── app/                        # Fragile legacy v1 baseline (8 Python modules)
├── solution/
│   ├── solve.sh                    # Harbor reference installer (Unix LF, 100755)
│   └── reference_app/              # Complete refactored M1-M4 reference (8 Python modules)
├── tests/
│   ├── __init__.py
│   ├── test.sh                     # Harbor verifier entrypoint -> reward.txt (Unix LF, 100755)
│   └── test_outputs.py             # 6 black-box tests (v1 regression + M1-M4 + SystemRandom E2E)
├── milestones/
│   ├── MILESTONES.md               # Milestone specification & Mermaid coupling DAG
│   ├── dag.json                    # Machine-readable M1->M2->M3->M4 DAG and 6 coupling edges
│   └── checkpoints/                # Standalone M1..M4 checkpoint tests
└── audit/
    ├── verify_harbor_layout.py     # Strict SHA-256 static bundle + live snapshot schema verifier
    ├── run_mutation_test.py        # 15 domain mutants in isolated tempdirs -> 15/15 (100%) kill
    ├── run_anti_cheat_audit.py     # 6 adversarial cheat vectors -> 6/6 blocked (reward=0)
    ├── run_model_trial.py          # Offline staged harness generating trace, metrics & logs
    ├── provenance_manifest.json    # Static SHA-256 manifest + live-run snapshot registry
    ├── mutation_report.json        # Live snapshot (byte_reproducible: false)
    ├── model_trial_trace.jsonl     # Live staged trace (byte_reproducible: false, chars_div_4)
    ├── anti_cheat_audit.md         # Live anti-cheat report (byte_reproducible: false)
    ├── reference_metrics.json      # Live 12h host benchmark metrics (byte_reproducible: false)
    └── logs/                       # Raw build, empty_fail, ref_pass, checkpoints, mutation, anti_cheat logs
```

## Clean-Host Reproduction Commands

Use an isolated workspace copy (`ref_ws/app/`) so `environment/app/` stays clean and untouched:

```bash
git clone https://github.com/chengcaiwei321-cell/clawhunt-18580-pulsestream-social.git
cd clawhunt-18580-pulsestream-social

# 0. Install pinned dependencies
pip install -r environment/requirements.txt

# 1. Verify empty baseline (clean v1 regression PASS, M1-M4 & E2E FAIL -> reward=0)
PYTHONPATH=environment python -m pytest tests/test_outputs.py -v

# 2. Verify reference solution & all 4 milestone checkpoints (12/12 PASS -> reward=1)
mkdir -p ref_ws/app
cp -f solution/reference_app/*.py ref_ws/app/
PYTHONPATH=ref_ws:. python -m pytest tests/test_outputs.py milestones/checkpoints/ -v

# 3. Verify Harbor layout, static SHA-256 bundle, 15/15 mutation kill, 6/6 anti-cheat, and staged trial
python audit/verify_harbor_layout.py
python audit/run_mutation_test.py
python audit/run_anti_cheat_audit.py
python audit/run_model_trial.py
```

## Reproducibility Policy

- **Static Source Files (40 files)**: Strictly verified via SHA-256 (`static_bundle_sha256` in `audit/provenance_manifest.json`) and enforced Unix LF line endings (zero CRLF).
- **Live-Run Audit Snapshots (10 files)**: Explicitly labeled `byte_reproducible: false` in `audit/provenance_manifest.json` and inside each artifact; wall-clock timings and RSS vary by host hardware while all pass/fail verdicts, 0-discrepancy checksums, 15/15 mutation kills, and 6/6 anti-cheat blocks reproduce deterministically.
