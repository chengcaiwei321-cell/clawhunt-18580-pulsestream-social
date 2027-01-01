# Verification Report (`PulseStream-Social` — ClawHunt `#18580` / `#09567`)

## 1. Benchmark Summary

- **Project**: `PulseStream-Social` (`task_id = "18580"`, `sub_id = "#09567"`, `difficulty = "hard"`, `deterministic_seed = 202618580`)
- **Domain / Task Type**: `social-content-pipeline` / `data-pipeline-refactoring`
- **Architecture**: Symmetric 8-module packages in `environment/app/` (fragile legacy v1 baseline) and `solution/reference_app/` (refactored M1–M4 reference): `__init__.py`, `models.py`, `replay_gen.py`, `schema_registry.py`, `watermark_window.py`, `idempotent_sink.py`, `backfill_runner.py`, `cli.py`.
- **File Count**: **51 tracked deliverables** (40 strictly SHA-256 verified Unix LF static source files + 10 live-run audit snapshots explicitly labeled `byte_reproducible: false` + `audit/provenance_manifest.json`).

---

## 2. Six-Criteria Verification Matrix

| # | Acceptance Criterion | Result | Evidence Artifact |
| :-: | :--- | :--- | :--- |
| 1 | Harbor environment complete & reproducible | **PASS** (40 static LF files SHA-256 verified, `100755` on `.sh`, clean Linux LF clone verified) | `task.toml`, `environment/Dockerfile`, `audit/provenance_manifest.json`, `audit/logs/build.log` |
| 2 | Reference passes, empty baseline fails | **PASS** (Empty baseline: `1 passed, 5 failed` -> `reward=0`; Reference: `6 passed` -> `reward=1`) | `audit/logs/empty_fail.log`, `audit/logs/ref_pass.log`, `audit/reference_metrics.json` |
| 3 | Mutation testing verification | **PASS** (**15 / 15 = 100.0%** domain mutants killed in isolated `TemporaryDirectory` runs) | `audit/run_mutation_test.py`, `audit/mutation_report.json`, `audit/logs/mutation.log` |
| 4 | Coupled milestones, DAG & checkpoints | **PASS** (`M1->M2->M3->M4` + 6 coupling edges; 4/4 checkpoints FAIL on baseline, 4/4 [6/6 cases] PASS on reference; 12/12 combined) | `milestones/MILESTONES.md`, `milestones/dag.json`, `milestones/checkpoints/test_m1..m4.py`, `audit/logs/checkpoints.log` |
| 5 | Staged model trial & anti-cheat audit | **PASS** (6-step staged trial JSONL with `estimate_method: "chars_div_4"` & `byte_reproducible: false`; **6 / 6** adversarial cheats blocked `reward=0`) | `audit/model_trial_trace.jsonl`, `audit/anti_cheat_audit.md`, `audit/logs/anti_cheat.log` |
| 6 | Originality & training/eval licensing | **PASS** (100% original from scratch; MIT + permanent AI training, evaluation & adaptation grant) | `LICENSE_AND_PROVENANCE.md`, `audit/provenance_manifest.json` |

---

## 3. Verbatim Pytest & Benchmark Snapshots (`byte_reproducible: false`)

### Empty Baseline (`environment/app/`) — `audit/logs/empty_fail.log`

```text
tests/test_outputs.py::test_v1_clean_event_ingestion_regression PASSED   [ 16%]
tests/test_outputs.py::test_m1_schema_registry_v1_v2_and_dlq_isolation FAILED [ 33%]
tests/test_outputs.py::test_m2_watermark_allowed_lateness_and_trending_corrections FAILED [ 50%]
tests/test_outputs.py::test_m3_idempotent_sqlite_wal_sink_reaction_state_and_dlq_replay FAILED [ 66%]
tests/test_outputs.py::test_m4_atomic_partition_backfill_lineage_and_zero_discrepancy_reconciliation FAILED [ 83%]
tests/test_outputs.py::test_e2e_12h_pipeline_sla_and_systemrandom_out_of_order_anticheat FAILED [100%]
========================= 5 failed, 1 passed in 0.46s =========================
```

### Reference Solution (`solution/reference_app/`) — `audit/logs/ref_pass.log`

```text
tests/test_outputs.py::test_v1_clean_event_ingestion_regression PASSED   [ 16%]
tests/test_outputs.py::test_m1_schema_registry_v1_v2_and_dlq_isolation PASSED [ 33%]
tests/test_outputs.py::test_m2_watermark_allowed_lateness_and_trending_corrections PASSED [ 50%]
tests/test_outputs.py::test_m3_idempotent_sqlite_wal_sink_reaction_state_and_dlq_replay PASSED [ 66%]
tests/test_outputs.py::test_m4_atomic_partition_backfill_lineage_and_zero_discrepancy_reconciliation PASSED [ 83%]
tests/test_outputs.py::test_e2e_12h_pipeline_sla_and_systemrandom_out_of_order_anticheat PASSED [100%]
============================== 6 passed in 1.47s ==============================
```

### 12-Hour Reference Benchmark (`audit/reference_metrics.json`)

- **Stream Conservation**: `3,938` raw records = `3,228` accepted + `390` duplicates skipped + `240` malformed DLQ + `80` `LATE_BEYOND_WATERMARK` DLQ (0 lost records).
- **Watermark Folding & Corrections**: `559` multi-hour late mobile events folded, `584` correction deltas emitted (`LATE_EVENT_FOLDED` + `REACTION_STATE_RECALC`).
- **Idempotency & Backfill**: Duplicate replay inserted `0` new rows; atomic 3-partition backfill (`2026-04-12T00..02`) recovered `26` ultra-late events (`3,254` total accepted events in SQLite WAL), replaced `267` rows, and reconciled with **0 discrepancies** (`post_backfill_checksum = 69bcbb20166563f14cb6c32136510767b4ffd768cf2c2287281d1041516c278f`).
- **Exact Integer Score Conservation**: `1,302 * 1 + (950 - 62) * 10 + 393 * 25 + 286 * 40 = 31,447 == total_score_pts`.
- **Host Performance Snapshot (`byte_reproducible: false`)**: `538.56 ms` (`7,312.09 events/s`), peak RSS `35.23 MB` (SLAs: `< 5,000 ms`, `>= 500 events/s`, `< 128 MB`, `journal_mode=wal`).

---

## 4. Three Rounds of Self-Review & Engineering Optimization

1. **Round 1 — Initial Audit Discovery & Checkpoint Deduplication**:
   - Eliminated duplicate pytest collection in `milestones/checkpoints/test_m1.py..test_m4.py` by aliasing imported verifier helpers with a leading underscore (`_run_m1`..`_run_e2e`), giving exact 6 + 6 = **12** non-duplicated test cases.
   - Executed initial 15-mutant suite: 14/15 killed, while `MUT-11` (bypassing the pre-watermark `event_id` existence check before `evaluate_event_timing`) survived because M3 tests had not yet tested a duplicate retry arriving *after* the watermark advanced beyond `allowed_lateness_ms`.
2. **Round 2 — Atomicity Hardening, Post-Watermark Dedup Guard & 15/15 Kill**:
   - Refactored `IdempotentSink.replay_dlq_batch()` to mark `dlq_events.replayed = 1` inside the **same single `BEGIN IMMEDIATE` transaction** as event ingestion (eliminating a two-transaction crash window).
   - Added explicit M3 post-watermark duplicate-retry verification (`late_retry.dlq_late_dropped == 0` and zero `LATE_BEYOND_WATERMARK` pollution) and explicit M4 cross-partition `p1` cascade delta verification (`unlike_count + 1`, `score_pts - 10`).
   - Added repository-wide hygiene & shared-module byte-identity assertions in `audit/verify_harbor_layout.py`.
   - Re-ran full audit suite: **15/15 (100.0%)** mutants killed, **6/6** anti-cheat vectors blocked (`reward=0`), **12/12** reference tests + checkpoints passed, **0** discrepancies.
3. **Round 3 — Manifest Seal, Unix LF Enforcement, `100755` Permissions & Clean Linux LF Clone Verification**:
   - Sealed `audit/provenance_manifest.json` (`40` static files SHA-256 verified, `10` live snapshots labeled `byte_reproducible: false`), committed cleanly on `main` with repo-local git identity (`core.autocrlf=false`, `core.eol=lf`, `100755` on `solution/solve.sh` and `tests/test.sh`).
   - Cloned into a fresh temporary directory via `git -c core.autocrlf=false -c core.eol=lf clone`, verified `python audit/verify_harbor_layout.py` PASS + baseline (`1 passed, 5 failed`) + reference (`12 passed`), and cleaned up the temporary clone.
