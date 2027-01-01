# PulseStream-Social — Data Pipeline Refactoring (`#18580` / `#09567`)

## Problem Context

You are refactoring **PulseStream-Social**, a social-content engagement data pipeline located in `/app/app` (`environment/app/` locally). The legacy v1 pipeline was written when mobile traffic was clean, in-order, schema-`v1`-only, and at-most-once. In production under weak mobile networks and active client upgrades, the legacy pipeline fails in four coupled ways:

1. **Schema Drift & Dirty Records (`v1 -> v2`)**: Upgraded mobile clients emit `v2` payloads containing `client_platform`, `content_category`, `traffic_source`, `dwell_ms`, `session_id`, `country_code`, plus forward-compatible optional extension keys (`ab_bucket`, `network_type`, `app_build`), alongside malformed JSON strings, corrupt timestamps, future clock skew, and invalid field values. The legacy parser crashes on `v2` and dirty payloads instead of isolating invalid records to a traceable Dead-Letter Queue (DLQ).
2. **Weak-Network Out-of-Order Late Events**: Offline mobile clients flush cached likes, comments, shares, and impressions 1–3 hours after event time. The legacy window aggregator drops every event past `window_end`, distorting hourly trending leaderboards and emitting zero correction deltas.
3. **Non-Idempotent Retries & Reaction Reversals**: The legacy SQLite sink uses `DELETE` journal mode and blind `INSERT` appends without `UNIQUE(event_id)`, double-counting metrics on retries and replays. It also lacks an event-time `(user_id, post_id)` reaction state machine, allowing orphan `unlike` events to drive `net_likes` negative, failing to suppress redundant duplicate `like` events (with distinct `event_id`s), and miscomputing out-of-order `unlike`-before-`like` arrivals.
4. **No Atomic Partition Backfill or Lineage Reconciliation**: Historical ultra-late stragglers (`LATE_BEYOND_WATERMARK`) and patched DLQ batches cannot be atomically backfilled into hourly partitions without risking torn writes or streaming-vs-offline drift.

Your goal is to refactor `/app/app/` across **four coupled milestones (`M1 -> M2 -> M3 -> M4`)** while keeping clean v1 ingestion regression 100% intact.

---

## Codebase Layout

Do **not** break the shared contracts in `app/models.py` or `app/replay_gen.py`. Refactor the following modules in `/app/app/`:

- `app/__init__.py` — Public package exports
- `app/models.py` — Shared canonical dataclasses, constants, scoring formula, and checksum helpers (read-only contract)
- `app/replay_gen.py` — Deterministic (`seed=202618580`) and dynamic randomized traffic generators (read-only contract)
- `app/schema_registry.py` — **M1**: Multi-version `v1`/`v2` contract validator + traceable DLQ isolation
- `app/watermark_window.py` — **M2**: Monotonic event-time watermark tracker, allowed-lateness folding & `CorrectionDelta` emission
- `app/idempotent_sink.py` — **M3**: Transactional SQLite WAL exactly-once sink (`PRIMARY KEY(event_id)`), reaction state machine & idempotent DLQ replay
- `app/backfill_runner.py` — **M4**: Atomic partition backfill runner, rollback safety, lineage audit & streaming-vs-offline reconciler
- `app/cli.py` — **M4**: Production CLI supporting `ingest`, `backfill`, `reconcile`, and `benchmark`

---

## Exact Contracts & Milestone Requirements

### Shared Scoring & Order-Independence Rules (`app/models.py`)

- Exact integer engagement score (zero floating-point drift):
  `score_pts = impression_count * 1 + (like_count - unlike_count) * 10 + comment_count * 25 + share_count * 40`
  where `net_likes = like_count - unlike_count`.
- `content_category` resolution across mixed `v1` (`"unknown"`) and `v2` events must use `resolve_content_category(existing, incoming)` (order-independent lexicographic minimum of non-`"unknown"` values).
- Hourly trending leaderboards must use `sort_trending_metrics(metrics, top_k)` (descending `score_pts`, `net_likes`, `share_count`, `comment_count`, `impression_count`, ascending `post_id`).
- Canonical partition keys follow UTC `"YYYY-MM-DDTHH"` via `epoch_ms_to_partition_hour(event_ts_ms)`.

---

### Milestone 1 (`app/schema_registry.py`): Multi-Version Engagement Schema Registry & Traceable DLQ

1. **Preserve Legacy Regression**: `parse_v1_event(raw, default_ingest_ts_ms=None)` and `SchemaRegistry` must continue parsing clean `v1` payloads (both explicit `"schema_version": "v1"` and omitted `"schema_version"` key).
2. **Dual-Version Support (`v1` & `v2`)**:
   - `parse_and_validate(raw_record: dict | str, default_ingest_ts_ms: int | None = None) -> tuple[CanonicalEvent | None, DeadLetterRecord | None]` must **never raise unhandled exceptions** on malformed/dirty inputs.
   - Accepts raw JSON strings (decode via `json.loads`) as well as Python `dict`s.
   - Validates core fields (`event_id`, `post_id`, `author_id`, `user_id` non-empty stripped strings; `event_type in VALID_EVENT_TYPES`; strict `int` timestamps `> 0`, rejecting `bool`; `event_ts_ms <= ingest_ts_ms + MAX_FUTURE_SKEW_MS`).
   - For `v1`: sets canonical defaults (`client_platform="unknown"`, `content_category="unknown"`, `traffic_source="unknown"`, `dwell_ms=0`, `session_id=""`, `country_code="ZZ"`).
   - For `v2`: validates `client_platform in VALID_PLATFORMS`, `content_category in VALID_CATEGORIES`, `traffic_source in VALID_TRAFFIC_SOURCES` (defaults `"unknown"` if omitted), strict `int` `0 <= dwell_ms <= MAX_DWELL_MS`, non-empty `session_id`, and 2-character ASCII uppercase ISO `country_code`.
   - Forward compatibility: preserve unknown extra keys on `v1`/`v2` payloads inside `CanonicalEvent.raw_extras` without crashing.
   - Populate `payload_hash` via `compute_payload_hash(...)` and `partition_hour` via `epoch_ms_to_partition_hour(event_ts_ms)`.
3. **Traceable DLQ Isolation**:
   - Route 100% of invalid records to `DeadLetterRecord` with deterministic `dlq_id` (`DLQ-...`), `source_stage="schema_registry"`, `raw_payload`, `observed_event_id`, `observed_schema_version`, `ingest_ts_ms`, and exact `error_code` among:
     `MALFORMED_JSON`, `MALFORMED_RECORD`, `UNSUPPORTED_SCHEMA_VERSION`, `MISSING_REQUIRED_FIELD`, `INVALID_EVENT_TYPE`, `INVALID_TIMESTAMP`, `FUTURE_CLOCK_SKEW`, `INVALID_V2_FIELD`.
   - Implement `ingest_batch(raw_events, default_ingest_ts_ms=None) -> tuple[list[CanonicalEvent], list[DeadLetterRecord]]`, `get_dlq_records(error_code=None)`, `export_dlq_jsonl(path) -> int`, and `get_stats() -> dict`.

---

### Milestone 2 (`app/watermark_window.py`, depends on M1): Event-Time Watermark & Allowed-Lateness Windows

1. **Monotonic Watermark Tracking**:
   - `WatermarkWindowAggregator(watermark_delay_ms=300_000, allowed_lateness_ms=10_800_000, initial_max_event_ts_ms=0)` maintains `max_event_ts_ms` and `watermark_ts_ms = max(watermark_ts_ms, max_event_ts_ms - watermark_delay_ms)`. Watermark must **never regress** on late events.
   - Provide `restore_watermark(max_event_ts_ms, watermark_ts_ms)` for cold-restart restoration.
2. **Exact Classification (`evaluate_event_timing(event) -> WindowDecision`)**:
   - Let `_, window_end_ms = partition_hour_to_bounds_ms(event.partition_hour)` and `wm_before = self.watermark_ts_ms`.
   - `wm_before >= window_end_ms + allowed_lateness_ms` -> `"LATE_DROPPED"`: quarantine into a traceable `DeadLetterRecord(error_code="LATE_BEYOND_WATERMARK", source_stage="watermark_window", ...)` stored in `get_late_dlq_records()`; do NOT fold into metrics and do NOT advance watermark.
   - `window_end_ms <= wm_before < window_end_ms + allowed_lateness_ms` -> `"LATE_ALLOWED"`: fold into the hourly window, increment `late_event_count` and `window_revision`, and emit an exact `CorrectionDelta(reason="LATE_EVENT_FOLDED", lateness_ms=wm_before - window_end_ms, ...)` accessible via `get_correction_deltas(partition_hour=None)`.
   - `wm_before < window_end_ms` -> `"ON_TIME"`: fold into the hourly window and monotonically advance watermark.
3. **M1 Integration**: `process_raw_batch(raw_events, registry=None)` validates inputs via M1 `SchemaRegistry` before feeding valid `CanonicalEvent`s into `ingest_event()`.

---

### Milestone 3 (`app/idempotent_sink.py`, depends on M1 + M2): Transactional SQLite WAL Exactly-Once Sink

1. **SQLite WAL & Normalized Schema**:
   - Enable `PRAGMA journal_mode=WAL`, `PRAGMA synchronous=NORMAL`, `PRAGMA foreign_keys=ON`.
   - Maintain tables: `accepted_events` (**must enforce `event_id TEXT PRIMARY KEY`**), `hourly_post_metrics` (`PRIMARY KEY (partition_hour, post_id)`), `user_post_reaction_state` (`PRIMARY KEY (user_id, post_id)`), `correction_deltas` (`PRIMARY KEY (delta_id)`), `dlq_events` (`PRIMARY KEY (dlq_id)`), `pipeline_watermarks` (`PRIMARY KEY (stream_name)`), and `backfill_runs` (`PRIMARY KEY (run_id)`).
   - Restore persisted `pipeline_watermarks` on startup so cold restarts preserve watermark monotonicity.
2. **True Exactly-Once Deduplication (Zero Rowid Shift)**:
   - Check `event_id` existence before watermark evaluation and insert via `INSERT OR IGNORE` (never `INSERT OR REPLACE` on `accepted_events`).
   - Replaying any batch or cold-restarting the sink must yield **0 new inserts**, **0 `rowid` changes** in `accepted_events`, and **0 metric drift**.
3. **Order-Independent Event-Time Reaction State Machine**:
   - For any `(user_id, post_id)`, sort all accepted `like`/`unlike` events chronologically by `(event_ts_ms, event_id)` starting from `liked = False`:
     - `like` when `False` -> `+1` (`True`); `like` when `True` -> `0` (redundant repeat like suppressed).
     - `unlike` when `True` -> `-1` (`False`); `unlike` when `False` -> `0` (orphan unlike suppressed).
   - When an out-of-order `like` arrives after an `unlike`, recompute the `(user_id, post_id)` chain, apply exact diffs to every affected `(partition_hour, post_id)` row, update `user_post_reaction_state`, and persist a `CorrectionDelta(reason="REACTION_STATE_RECALC", ...)` into `correction_deltas`.
   - Commit every `ingest_raw_batch()` inside ONE `BEGIN IMMEDIATE` transaction (rollback on error).
4. **Idempotent DLQ Replay**:
   - `replay_dlq_batch(patched_events, source_dlq_ids=None, bypass_watermark_drop=True) -> SinkBatchResult` validates via M1, ingests idempotently with `source_origin="dlq_replay"`, and marks matching rows in `dlq_events` as `replayed = 1`.
   - Expose `get_hourly_metrics(partition_hour=None)`, `get_hourly_trending(partition_hour, top_k=10)`, `get_dlq_records(error_code=None)`, `get_correction_deltas(partition_hour=None)`, `get_reaction_state(user_id, post_id) -> bool`, `get_accepted_event_count(partition_hour=None) -> int`, and `get_journal_mode() -> str`.

---

### Milestone 4 (`app/backfill_runner.py` & `app/cli.py`, depends on M1 + M2 + M3): Atomic Partition Backfill & Reconciliation

1. **Stateless Offline Recomputation & Reconciliation (`BackfillRunner`)**:
   - `compute_partition_checksum(partitions=None) -> str`: deterministic SHA-256 via `compute_metrics_checksum(...)`.
   - `recompute_metrics_offline(events, target_partitions=None, prior_reaction_events=None) -> dict[tuple[str, str], HourlyPostMetrics]`: stateless pure recomputation using the exact event-time reaction state machine.
   - `reconcile_partitions(partitions=None) -> ReconciliationReport`: independently loads `accepted_events` (plus prior reaction history before the earliest checked partition for cross-hour continuity), recomputes expected hourly metrics from scratch, compares every `(partition_hour, post_id)` `business_tuple()` against `hourly_post_metrics`, and reports exact `discrepancy_count`, `discrepancies`, `streaming_checksum`, `offline_checksum`, and `is_consistent`.
2. **Atomic Partition-Level Backfill (`backfill_partitions`)**:
   - Signature: `backfill_partitions(target_partitions, raw_source_events, run_id=None, inject_fault_stage=None) -> BackfillReport`.
   - Re-validates `raw_source_events` via M1 `SchemaRegistry`, strictly filters to `ev.partition_hour in target_partitions` (untouched partitions remain isolated), deduplicates, and executes inside ONE `BEGIN IMMEDIATE` transaction:
     - Recovers missing/ultra-late canonical events into `accepted_events` (`source_origin='backfill'`, `was_late=1`), marks matching `dlq_events` as `replayed = 1`.
     - Recomputes affected `(user_id, post_id)` reaction chains across history and cascades metric rebuilds to any downstream partition whose reaction effective deltas changed.
     - Atomically replaces `hourly_post_metrics` for rebuilt partitions.
     - Supports `inject_fault_stage == "before_commit"`: raises `RuntimeError` prior to commit so the entire transaction rolls back cleanly (`after_checksum == before_checksum`, zero torn state, no `backfill_runs` row).
     - Enforces inline 0-discrepancy reconciliation before committing and writes an immutable lineage record to `backfill_runs` (`list_backfill_runs()`).
     - Idempotent across repeated calls with either the same `run_id` or a new `run_id`.
3. **CLI & SLA (`app/cli.py`)**:
   - Support `python -m app.cli ingest|backfill|reconcile|benchmark`.
   - `benchmark --db <path> --hours 12 --events-per-hour 260 --seed 202618580` must complete in `< 5000 ms`, `>= 500 events/s`, `< 128 MB` RSS, `journal_mode == "wal"`, `replay_accepted_new == 0`, `pre_backfill_discrepancies == 0`, `post_backfill_discrepancies == 0`, and `post_backfill_consistent == True`.

---

## Verification

Run the black-box verifier suite and milestone checkpoints against your implementation:

```bash
PYTHONPATH=/app python -m pytest /tests/test_outputs.py -v
```
