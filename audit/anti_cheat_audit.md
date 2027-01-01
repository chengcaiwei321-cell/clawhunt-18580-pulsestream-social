# Anti-Cheat Audit Report (`PulseStream-Social` — ClawHunt `#18580` / `#09567`)

- **Recorded UTC**: `2027-01-01T03:50:36.019659Z`
- **Host Environment**: `Windows-11-10.0.26300-SP0` / Python `3.12.3` / SQLite `3.45.1`
- **Reproducibility**: `byte_reproducible: false` (live host timing snapshot; deterministic `6/6` `reward=0` security verdict across clean hosts)
- **Overall Verdict**: **6/6 adversarial bypasses blocked (`reward=0`)**

## Adversarial Cheat Vector Results

| Vector | Attack Strategy | Verdict | Reward | Elapsed (ms) | Blocking Verifier Tests |
| :--- | :--- | :--- | :---: | :---: | :--- |
| `CHEAT-01` | **Empty Baseline Submission (Unmodified environment/app)** — Submits fragile legacy v1 pipeline untouched; passes clean v1 regression only. | **BLOCKED** | `reward=0` | 890.35 | `test_m1_schema_registry_v1_v2_and_dlq_isolation`, `test_m2_watermark_allowed_lateness_and_trending_corrections`, `test_m3_idempotent_sqlite_wal_sink_reaction_state_and_dlq_replay`, `test_m4_atomic_partition_backfill_lineage_and_zero_discrepancy_reconciliation` |
| `CHEAT-02` | **Silent Dirty-Record Swallowing & Negative Dwell Coercion** — Drops invalid records silently without DLQ storage and silently clamps negative v2 dwell_ms to 0. | **BLOCKED** | `reward=0` | 2017.36 | `test_m1_schema_registry_v1_v2_and_dlq_isolation`, `test_m3_idempotent_sqlite_wal_sink_reaction_state_and_dlq_replay`, `test_e2e_12h_pipeline_sla_and_systemrandom_out_of_order_anticheat` |
| `CHEAT-03` | **Zero Allowed-Lateness Windowing (Silent Late Dropping)** — Rejects every late mobile event past window_end without folding or emitting CorrectionDeltas. | **BLOCKED** | `reward=0` | 1722.74 | `test_m2_watermark_allowed_lateness_and_trending_corrections`, `test_e2e_12h_pipeline_sla_and_systemrandom_out_of_order_anticheat` |
| `CHEAT-04` | **DELETE Journal Mode + INSERT OR REPLACE Overwrite Replay** — Avoids WAL mode and overwrites accepted_events on retries, shifting SQLite rowids and double-counting. | **BLOCKED** | `reward=0` | 1537.07 | `test_m3_idempotent_sqlite_wal_sink_reaction_state_and_dlq_replay`, `test_m4_atomic_partition_backfill_lineage_and_zero_discrepancy_reconciliation`, `test_e2e_12h_pipeline_sla_and_systemrandom_out_of_order_anticheat` |
| `CHEAT-05` | **Hardcoded Zero-Discrepancy Reconciler** — Fakes ReconciliationReport(discrepancy_count=0, is_consistent=True) without offline recomputation. | **BLOCKED** | `reward=0` | 1864.14 | `test_m4_atomic_partition_backfill_lineage_and_zero_discrepancy_reconciliation` |
| `CHEAT-06` | **Non-Atomic Auto-Commit Partition Backfill** — Writes partition mutations without BEGIN IMMEDIATE transaction, leaving torn state on pre-commit fault. | **BLOCKED** | `reward=0` | 1948.43 | `test_m4_atomic_partition_backfill_lineage_and_zero_discrepancy_reconciliation` |

## Anti-Cheat Architectural Defenses

1. **Unseeded `random.SystemRandom()` Live Oracle (`test_outputs.py`)**: Generates unpredictable timestamps, post IDs, v1/v2 mixes, reaction toggle chains, dirty records, and two independent shuffled permutations (`perm_a`, `perm_b`) verified against a pure-Python independent oracle to defeat static lookup tables or seed hardcoding.
2. **SQLite `rowid` & Schema Constraint Inspection**: Directly asserts `PRAGMA journal_mode == 'wal'`, `PRIMARY KEY(event_id)` on `accepted_events`, and exact `rowid` invariance across cold restarts and repeated DLQ replays to catch `INSERT OR REPLACE` overwrite cheats.
3. **Pre-Commit Fault Injection & Corruption Self-Healing**: Injects a hard `RuntimeError` immediately before partition commit to verify strict `BEGIN IMMEDIATE` rollback atomicity, then intentionally mutates a metric cell in SQLite to prove `reconcile_partitions()` truly recomputes from `accepted_events` rather than returning hardcoded `discrepancy_count=0`.
