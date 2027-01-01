# PulseStream-Social Milestones & Coupling DAG (`#18580` / `#09567`)

## Overview

`PulseStream-Social` decomposes the hard social-content streaming/batch data pipeline refactoring into **4 tightly coupled milestones (`M1 -> M2 -> M3 -> M4`)**. Each milestone directly consumes the canonical contracts, state transitions, or persistent tables produced by upstream milestones, preventing isolated toy implementations.

## Milestone Dependency DAG

```mermaid
flowchart LR
    M0["M0: Legacy v1 Baseline\n(Clean in-order v1 ingestion)"]
    M1["M1: Schema Registry & DLQ\n(schema_registry.py)"]
    M2["M2: Watermark & Late Windows\n(watermark_window.py)"]
    M3["M3: Idempotent SQLite WAL Sink\n(idempotent_sink.py)"]
    M4["M4: Atomic Partition Backfill & CLI\n(backfill_runner.py + cli.py)"]

    M0 -->|"Preserve v1 regression"| M1
    M1 -->|"CanonicalEvent + DLQ"| M2
    M1 -->|"Validated payloads + DLQ rows"| M3
    M2 -->|"Monotonic watermark + CorrectionDelta"| M3
    M1 -->|"Raw log re-validation"| M4
    M2 -->|"LATE_BEYOND_WATERMARK recovery"| M4
    M3 -->|"SQLite WAL + reaction state machine"| M4
```

## Milestone Specifications & Checkpoint Verification

| Milestone | Owned Modules | Dependencies | Core Invariants Verified | Checkpoint File |
| :--- | :--- | :--- | :--- | :--- |
| **M1** | `schema_registry.py` | Baseline v1 compatibility | Backward-compatible `v1` + enriched `v2` contract validation (forward-compatible `raw_extras`), zero unhandled crashes on dirty records, 100% traceable DLQ isolation with deterministic `dlq_id` & JSONL export | `milestones/checkpoints/test_m1.py` |
| **M2** | `watermark_window.py` | M1 | Monotonic event-time watermark (`max_event_ts_ms - watermark_delay_ms`), configurable multi-hour `allowed_lateness_ms` folding, exact `CorrectionDelta` emission, trending rank correction, and `LATE_BEYOND_WATERMARK` DLQ quarantine | `milestones/checkpoints/test_m2.py` |
| **M3** | `idempotent_sink.py` | M1, M2 | SQLite WAL 7-table schema with `PRIMARY KEY(event_id)`, zero rowid-shift duplicate suppression across cold restarts & DLQ replays, order-independent event-time `(user_id, post_id)` like/unlike state machine (`REACTION_STATE_RECALC`), persistent watermark & DLQ tables | `milestones/checkpoints/test_m3.py` |
| **M4** | `backfill_runner.py`, `cli.py` | M1, M2, M3 | Single-transaction atomic partition swap (`BEGIN IMMEDIATE` + full rollback on injected fault), strict partition isolation, ultra-late recovery with cross-partition reaction cascade, `backfill_runs` lineage audit, `reconcile_partitions()` proving 0 discrepancy & bit-for-bit checksum match, 12h CLI SLA + `SystemRandom` order-invariance | `milestones/checkpoints/test_m4.py` |
