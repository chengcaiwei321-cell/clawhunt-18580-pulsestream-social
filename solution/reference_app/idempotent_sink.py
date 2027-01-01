"""M3: Transactional SQLite WAL exactly-once sink with UNIQUE(event_id) & reaction state machine (depends on M1 + M2)."""

from __future__ import annotations

import hashlib
import sqlite3
from pathlib import Path
from typing import Any, Iterable, Sequence

from .models import (
    DEFAULT_ALLOWED_LATENESS_MS,
    DEFAULT_WATERMARK_DELAY_MS,
    SCORE_WEIGHTS,
    CanonicalEvent,
    DeadLetterRecord,
    HourlyPostMetrics,
    SinkBatchResult,
    TrendingEntry,
    compute_score_pts,
    resolve_content_category,
    sort_trending_metrics,
)
from .schema_registry import SchemaRegistry
from .watermark_window import WatermarkWindowAggregator

SCHEMA_DDL = """
CREATE TABLE IF NOT EXISTS accepted_events (
    event_id TEXT PRIMARY KEY,
    schema_version TEXT NOT NULL,
    event_type TEXT NOT NULL,
    post_id TEXT NOT NULL,
    author_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    event_ts_ms INTEGER NOT NULL,
    ingest_ts_ms INTEGER NOT NULL,
    partition_hour TEXT NOT NULL,
    client_platform TEXT NOT NULL,
    content_category TEXT NOT NULL,
    traffic_source TEXT NOT NULL,
    dwell_ms INTEGER NOT NULL,
    session_id TEXT NOT NULL,
    country_code TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    was_late INTEGER NOT NULL DEFAULT 0,
    applied_effective_delta INTEGER NOT NULL DEFAULT 0,
    source_origin TEXT NOT NULL DEFAULT 'stream'
);

CREATE INDEX IF NOT EXISTS idx_accepted_user_post_ts
    ON accepted_events (user_id, post_id, event_ts_ms, event_id);

CREATE INDEX IF NOT EXISTS idx_accepted_partition_post
    ON accepted_events (partition_hour, post_id);

CREATE TABLE IF NOT EXISTS hourly_post_metrics (
    partition_hour TEXT NOT NULL,
    post_id TEXT NOT NULL,
    author_id TEXT NOT NULL,
    content_category TEXT NOT NULL,
    impression_count INTEGER NOT NULL DEFAULT 0,
    like_count INTEGER NOT NULL DEFAULT 0,
    unlike_count INTEGER NOT NULL DEFAULT 0,
    net_likes INTEGER NOT NULL DEFAULT 0,
    comment_count INTEGER NOT NULL DEFAULT 0,
    share_count INTEGER NOT NULL DEFAULT 0,
    total_dwell_ms INTEGER NOT NULL DEFAULT 0,
    accepted_event_count INTEGER NOT NULL DEFAULT 0,
    late_event_count INTEGER NOT NULL DEFAULT 0,
    score_pts INTEGER NOT NULL DEFAULT 0,
    window_revision INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (partition_hour, post_id)
);

CREATE TABLE IF NOT EXISTS user_post_reaction_state (
    user_id TEXT NOT NULL,
    post_id TEXT NOT NULL,
    is_liked INTEGER NOT NULL DEFAULT 0,
    last_event_ts_ms INTEGER NOT NULL,
    last_event_id TEXT NOT NULL,
    transition_count INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (user_id, post_id)
);

CREATE TABLE IF NOT EXISTS correction_deltas (
    delta_id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL,
    partition_hour TEXT NOT NULL,
    post_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    watermark_ts_ms INTEGER NOT NULL,
    event_ts_ms INTEGER NOT NULL,
    lateness_ms INTEGER NOT NULL,
    impression_delta INTEGER NOT NULL DEFAULT 0,
    like_delta INTEGER NOT NULL DEFAULT 0,
    unlike_delta INTEGER NOT NULL DEFAULT 0,
    net_likes_delta INTEGER NOT NULL DEFAULT 0,
    comment_delta INTEGER NOT NULL DEFAULT 0,
    share_delta INTEGER NOT NULL DEFAULT 0,
    dwell_ms_delta INTEGER NOT NULL DEFAULT 0,
    score_pts_delta INTEGER NOT NULL DEFAULT 0,
    new_revision INTEGER NOT NULL DEFAULT 1
);

CREATE INDEX IF NOT EXISTS idx_correction_deltas_partition
    ON correction_deltas (partition_hour, post_id);

CREATE TABLE IF NOT EXISTS dlq_events (
    dlq_id TEXT PRIMARY KEY,
    raw_payload TEXT NOT NULL,
    error_code TEXT NOT NULL,
    error_detail TEXT NOT NULL,
    source_stage TEXT NOT NULL,
    observed_event_id TEXT,
    observed_schema_version TEXT,
    ingest_ts_ms INTEGER NOT NULL,
    replayed INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS pipeline_watermarks (
    stream_name TEXT PRIMARY KEY,
    max_event_ts_ms INTEGER NOT NULL,
    watermark_ts_ms INTEGER NOT NULL,
    watermark_delay_ms INTEGER NOT NULL,
    allowed_lateness_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS backfill_runs (
    run_id TEXT PRIMARY KEY,
    target_partitions_json TEXT NOT NULL,
    status TEXT NOT NULL,
    events_scanned INTEGER NOT NULL,
    events_accepted INTEGER NOT NULL,
    events_dlq INTEGER NOT NULL,
    late_recovered_count INTEGER NOT NULL,
    duplicates_skipped INTEGER NOT NULL,
    rows_replaced INTEGER NOT NULL,
    before_checksum TEXT NOT NULL,
    after_checksum TEXT NOT NULL,
    discrepancy_count INTEGER NOT NULL,
    started_at_utc TEXT NOT NULL,
    finished_at_utc TEXT NOT NULL
);
"""


def compute_reaction_effective_deltas(
    reaction_rows: Sequence[tuple[str, str, int, str]],
) -> tuple[dict[str, int], bool, int, str, int]:
    """Event-time ordered (user_id, post_id) reaction state machine.

    Input items: (event_id, event_type, event_ts_ms, partition_hour)
    Sorted chronologically by (event_ts_ms, event_id), guaranteeing order-independent
    effective deltas across arbitrary streaming arrival orders and offline backfills:
      - like when not liked   -> +1 (transitions False -> True)
      - like when liked       ->  0 (redundant repeat like suppressed)
      - unlike when liked     -> -1 (valid cancellation reversal, True -> False)
      - unlike when not liked ->  0 (orphan unlike suppressed)
    """
    ordered = sorted(reaction_rows, key=lambda item: (item[2], item[0]))
    liked = False
    deltas: dict[str, int] = {}
    transitions = 0
    last_ts = 0
    last_eid = ""

    for event_id, event_type, event_ts_ms, _partition_hour in ordered:
        last_ts = event_ts_ms
        last_eid = event_id
        if event_type == "like":
            if not liked:
                liked = True
                deltas[event_id] = 1
                transitions += 1
            else:
                deltas[event_id] = 0
        elif event_type == "unlike":
            if liked:
                liked = False
                deltas[event_id] = -1
                transitions += 1
            else:
                deltas[event_id] = 0
    return deltas, liked, last_ts, last_eid, transitions


def _make_sink_delta_id(
    trigger_event_id: str,
    target_event_id: str,
    partition_hour: str,
    reason: str,
    revision: int,
) -> str:
    digest = hashlib.sha256(
        f"{trigger_event_id}|{target_event_id}|{partition_hour}|{reason}|{revision}".encode("utf-8")
    ).hexdigest()[:16]
    return f"SDELTA-{digest}"


class IdempotentSink:
    """Transactional SQLite WAL exactly-once engagement sink coupled to M1 and M2."""

    def __init__(
        self,
        db_path: str | Path,
        watermark_delay_ms: int = DEFAULT_WATERMARK_DELAY_MS,
        allowed_lateness_ms: int = DEFAULT_ALLOWED_LATENESS_MS,
        schema_registry: SchemaRegistry | None = None,
    ) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.watermark_delay_ms = watermark_delay_ms
        self.allowed_lateness_ms = allowed_lateness_ms
        self.registry = schema_registry or SchemaRegistry()
        self.aggregator = WatermarkWindowAggregator(
            watermark_delay_ms=watermark_delay_ms,
            allowed_lateness_ms=allowed_lateness_ms,
        )
        self._init_schema_and_restore_watermark()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    def _init_schema_and_restore_watermark(self) -> None:
        conn = self._connect()
        try:
            conn.executescript(SCHEMA_DDL)
            row = conn.execute(
                "SELECT max_event_ts_ms, watermark_ts_ms FROM pipeline_watermarks WHERE stream_name = 'default'"
            ).fetchone()
            if row is not None:
                self.aggregator.restore_watermark(
                    int(row["max_event_ts_ms"]), int(row["watermark_ts_ms"])
                )
        finally:
            conn.close()

    def _persist_dlq(self, conn: sqlite3.Connection, rec: DeadLetterRecord) -> None:
        conn.execute(
            """
            INSERT OR IGNORE INTO dlq_events (
                dlq_id, raw_payload, error_code, error_detail, source_stage,
                observed_event_id, observed_schema_version, ingest_ts_ms, replayed
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                rec.dlq_id,
                rec.raw_payload,
                rec.error_code,
                rec.error_detail,
                rec.source_stage,
                rec.observed_event_id,
                rec.observed_schema_version,
                rec.ingest_ts_ms,
                1 if rec.replayed else 0,
            ),
        )

    def _ensure_metric_row(
        self,
        conn: sqlite3.Connection,
        partition_hour: str,
        post_id: str,
        author_id: str,
        content_category: str,
    ) -> sqlite3.Row:
        row = conn.execute(
            "SELECT * FROM hourly_post_metrics WHERE partition_hour = ? AND post_id = ?",
            (partition_hour, post_id),
        ).fetchone()
        if row is None:
            conn.execute(
                """
                INSERT INTO hourly_post_metrics (
                    partition_hour, post_id, author_id, content_category,
                    impression_count, like_count, unlike_count, net_likes,
                    comment_count, share_count, total_dwell_ms,
                    accepted_event_count, late_event_count, score_pts, window_revision
                ) VALUES (?, ?, ?, ?, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1)
                """,
                (partition_hour, post_id, author_id, content_category),
            )
            row = conn.execute(
                "SELECT * FROM hourly_post_metrics WHERE partition_hour = ? AND post_id = ?",
                (partition_hour, post_id),
            ).fetchone()
        return row

    def _apply_metric_update(
        self,
        conn: sqlite3.Connection,
        *,
        partition_hour: str,
        post_id: str,
        author_id: str,
        incoming_category: str,
        d_imp: int = 0,
        d_like: int = 0,
        d_unlike: int = 0,
        d_com: int = 0,
        d_shr: int = 0,
        d_dwell: int = 0,
        d_accepted: int = 0,
        d_late: int = 0,
        bump_revision: bool = False,
    ) -> int:
        row = self._ensure_metric_row(conn, partition_hour, post_id, author_id, incoming_category)
        cat = resolve_content_category(row["content_category"], incoming_category)
        imp = int(row["impression_count"]) + d_imp
        lik = int(row["like_count"]) + d_like
        unl = int(row["unlike_count"]) + d_unlike
        net_l = lik - unl
        com = int(row["comment_count"]) + d_com
        shr = int(row["share_count"]) + d_shr
        dwell = int(row["total_dwell_ms"]) + d_dwell
        acc = int(row["accepted_event_count"]) + d_accepted
        late = int(row["late_event_count"]) + d_late
        score = compute_score_pts(imp, lik, unl, com, shr)
        rev = int(row["window_revision"]) + (1 if bump_revision else 0)

        conn.execute(
            """
            UPDATE hourly_post_metrics
            SET content_category = ?,
                impression_count = ?,
                like_count = ?,
                unlike_count = ?,
                net_likes = ?,
                comment_count = ?,
                share_count = ?,
                total_dwell_ms = ?,
                accepted_event_count = ?,
                late_event_count = ?,
                score_pts = ?,
                window_revision = ?
            WHERE partition_hour = ? AND post_id = ?
            """,
            (
                cat,
                imp,
                lik,
                unl,
                net_l,
                com,
                shr,
                dwell,
                acc,
                late,
                score,
                rev,
                partition_hour,
                post_id,
            ),
        )
        return rev

    def _insert_correction_delta(
        self,
        conn: sqlite3.Connection,
        *,
        trigger_event_id: str,
        target_event_id: str,
        partition_hour: str,
        post_id: str,
        reason: str,
        watermark_ts_ms: int,
        event_ts_ms: int,
        lateness_ms: int,
        d_imp: int,
        d_like: int,
        d_unlike: int,
        d_com: int,
        d_shr: int,
        d_dwell: int,
        new_revision: int,
    ) -> None:
        d_net = d_like - d_unlike
        d_score = (
            d_imp * SCORE_WEIGHTS["impression"]
            + d_net * SCORE_WEIGHTS["like"]
            + d_com * SCORE_WEIGHTS["comment"]
            + d_shr * SCORE_WEIGHTS["share"]
        )
        delta_id = _make_sink_delta_id(
            trigger_event_id, target_event_id, partition_hour, reason, new_revision
        )
        conn.execute(
            """
            INSERT OR IGNORE INTO correction_deltas (
                delta_id, event_id, partition_hour, post_id, reason,
                watermark_ts_ms, event_ts_ms, lateness_ms,
                impression_delta, like_delta, unlike_delta, net_likes_delta,
                comment_delta, share_delta, dwell_ms_delta, score_pts_delta, new_revision
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                delta_id,
                target_event_id,
                partition_hour,
                post_id,
                reason,
                watermark_ts_ms,
                event_ts_ms,
                lateness_ms,
                d_imp,
                d_like,
                d_unlike,
                d_net,
                d_com,
                d_shr,
                d_dwell,
                d_score,
                new_revision,
            ),
        )

    def _process_single_event_in_tx(
        self,
        conn: sqlite3.Connection,
        ev: CanonicalEvent,
        *,
        source_origin: str,
        bypass_watermark_drop: bool,
    ) -> tuple[str, int]:
        """Insert a single validated event idempotently inside an active SQLite transaction.

        Returns (outcome, deltas_emitted) where outcome in {'ACCEPTED_ON_TIME', 'ACCEPTED_LATE', 'DUPLICATE', 'LATE_DROPPED'}.
        """
        exists = conn.execute(
            "SELECT 1 FROM accepted_events WHERE event_id = ?", (ev.event_id,)
        ).fetchone()
        if exists is not None:
            return "DUPLICATE", 0

        if bypass_watermark_drop:
            # Used only for explicit late DLQ recovery while still recording late flag
            is_late = True
            lateness_ms = max(0, self.aggregator.watermark_ts_ms - ev.event_ts_ms)
            wm_after = self.aggregator.watermark_ts_ms
        else:
            decision = self.aggregator.evaluate_event_timing(ev)
            if decision.status == "LATE_DROPPED":
                if decision.dlq_record is not None:
                    self._persist_dlq(conn, decision.dlq_record)
                return "LATE_DROPPED", 0
            is_late = decision.status == "LATE_ALLOWED"
            lateness_ms = decision.lateness_ms
            wm_after = decision.watermark_after_ms

        initial_delta = 0 if ev.event_type in ("like", "unlike") else 1
        cur = conn.execute(
            """
            INSERT OR IGNORE INTO accepted_events (
                event_id, schema_version, event_type, post_id, author_id, user_id,
                event_ts_ms, ingest_ts_ms, partition_hour,
                client_platform, content_category, traffic_source, dwell_ms,
                session_id, country_code, payload_hash,
                was_late, applied_effective_delta, source_origin
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                ev.event_id,
                ev.schema_version,
                ev.event_type,
                ev.post_id,
                ev.author_id,
                ev.user_id,
                ev.event_ts_ms,
                ev.ingest_ts_ms,
                ev.partition_hour,
                ev.client_platform,
                ev.content_category,
                ev.traffic_source,
                ev.dwell_ms,
                ev.session_id,
                ev.country_code,
                ev.payload_hash,
                1 if is_late else 0,
                initial_delta,
                source_origin,
            ),
        )
        if cur.rowcount == 0:
            return "DUPLICATE", 0

        deltas_emitted = 0

        if ev.event_type in ("impression", "comment", "share"):
            d_imp = 1 if ev.event_type == "impression" else 0
            d_com = 1 if ev.event_type == "comment" else 0
            d_shr = 1 if ev.event_type == "share" else 0
            new_rev = self._apply_metric_update(
                conn,
                partition_hour=ev.partition_hour,
                post_id=ev.post_id,
                author_id=ev.author_id,
                incoming_category=ev.content_category,
                d_imp=d_imp,
                d_com=d_com,
                d_shr=d_shr,
                d_dwell=ev.dwell_ms,
                d_accepted=1,
                d_late=1 if is_late else 0,
                bump_revision=is_late,
            )
            if is_late:
                self._insert_correction_delta(
                    conn,
                    trigger_event_id=ev.event_id,
                    target_event_id=ev.event_id,
                    partition_hour=ev.partition_hour,
                    post_id=ev.post_id,
                    reason="LATE_EVENT_FOLDED",
                    watermark_ts_ms=wm_after,
                    event_ts_ms=ev.event_ts_ms,
                    lateness_ms=lateness_ms,
                    d_imp=d_imp,
                    d_like=0,
                    d_unlike=0,
                    d_com=d_com,
                    d_shr=d_shr,
                    d_dwell=ev.dwell_ms,
                    new_revision=new_rev,
                )
                deltas_emitted += 1
        else:
            # First record non-reaction accounting (accepted_event_count, dwell, late flag, category)
            self._apply_metric_update(
                conn,
                partition_hour=ev.partition_hour,
                post_id=ev.post_id,
                author_id=ev.author_id,
                incoming_category=ev.content_category,
                d_dwell=ev.dwell_ms,
                d_accepted=1,
                d_late=1 if is_late else 0,
                bump_revision=False,
            )

            # Recompute event-time ordered reaction state machine for (user_id, post_id)
            rows = conn.execute(
                """
                SELECT event_id, event_type, event_ts_ms, partition_hour, author_id,
                       content_category, applied_effective_delta
                FROM accepted_events
                WHERE user_id = ? AND post_id = ? AND event_type IN ('like', 'unlike')
                ORDER BY event_ts_ms ASC, event_id ASC
                """,
                (ev.user_id, ev.post_id),
            ).fetchall()

            tuples = [
                (r["event_id"], r["event_type"], int(r["event_ts_ms"]), r["partition_hour"])
                for r in rows
            ]
            new_deltas, is_liked, last_ts, last_eid, transitions = compute_reaction_effective_deltas(
                tuples
            )

            conn.execute(
                """
                INSERT INTO user_post_reaction_state (
                    user_id, post_id, is_liked, last_event_ts_ms, last_event_id, transition_count
                ) VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(user_id, post_id) DO UPDATE SET
                    is_liked = excluded.is_liked,
                    last_event_ts_ms = excluded.last_event_ts_ms,
                    last_event_id = excluded.last_event_id,
                    transition_count = excluded.transition_count
                """,
                (ev.user_id, ev.post_id, 1 if is_liked else 0, last_ts, last_eid, transitions),
            )

            self_delta_emitted = False
            for r in rows:
                rid = r["event_id"]
                old_eff = int(r["applied_effective_delta"])
                new_eff = new_deltas[rid]
                if new_eff == old_eff:
                    continue

                d_like = (1 if new_eff == 1 else 0) - (1 if old_eff == 1 else 0)
                d_unlike = (1 if new_eff == -1 else 0) - (1 if old_eff == -1 else 0)
                conn.execute(
                    "UPDATE accepted_events SET applied_effective_delta = ? WHERE event_id = ?",
                    (new_eff, rid),
                )

                is_trigger = rid == ev.event_id
                need_correction = (is_trigger and is_late) or (not is_trigger)
                new_rev = self._apply_metric_update(
                    conn,
                    partition_hour=r["partition_hour"],
                    post_id=ev.post_id,
                    author_id=r["author_id"],
                    incoming_category=r["content_category"],
                    d_like=d_like,
                    d_unlike=d_unlike,
                    bump_revision=need_correction,
                )
                if need_correction:
                    reason = "LATE_EVENT_FOLDED" if is_trigger else "REACTION_STATE_RECALC"
                    self._insert_correction_delta(
                        conn,
                        trigger_event_id=ev.event_id,
                        target_event_id=rid,
                        partition_hour=r["partition_hour"],
                        post_id=ev.post_id,
                        reason=reason,
                        watermark_ts_ms=wm_after,
                        event_ts_ms=int(r["event_ts_ms"]),
                        lateness_ms=lateness_ms if is_trigger else max(0, wm_after - int(r["event_ts_ms"])),
                        d_imp=0,
                        d_like=d_like,
                        d_unlike=d_unlike,
                        d_com=0,
                        d_shr=0,
                        d_dwell=ev.dwell_ms if is_trigger else 0,
                        new_revision=new_rev,
                    )
                    deltas_emitted += 1
                    if is_trigger:
                        self_delta_emitted = True

            # Even if a late reaction was suppressed (eff_delta=0), emit traceable late delta
            if is_late and not self_delta_emitted:
                new_rev = self._apply_metric_update(
                    conn,
                    partition_hour=ev.partition_hour,
                    post_id=ev.post_id,
                    author_id=ev.author_id,
                    incoming_category=ev.content_category,
                    bump_revision=True,
                )
                self._insert_correction_delta(
                    conn,
                    trigger_event_id=ev.event_id,
                    target_event_id=ev.event_id,
                    partition_hour=ev.partition_hour,
                    post_id=ev.post_id,
                    reason="LATE_EVENT_FOLDED",
                    watermark_ts_ms=wm_after,
                    event_ts_ms=ev.event_ts_ms,
                    lateness_ms=lateness_ms,
                    d_imp=0,
                    d_like=0,
                    d_unlike=0,
                    d_com=0,
                    d_shr=0,
                    d_dwell=ev.dwell_ms,
                    new_revision=new_rev,
                )
                deltas_emitted += 1

        return ("ACCEPTED_LATE" if is_late else "ACCEPTED_ON_TIME"), deltas_emitted

    def ingest_raw_batch(
        self,
        raw_events: Iterable[dict[str, Any] | str],
        source_origin: str = "stream",
        bypass_watermark_drop: bool = False,
        mark_replayed_dlq_ids: Iterable[str] | None = None,
    ) -> SinkBatchResult:
        """Atomically validate (M1), watermark-evaluate (M2), deduplicate & commit (M3) a raw batch."""
        raw_list = list(raw_events)
        accepted_events, malformed_dlq = self.registry.ingest_batch(raw_list)
        dlq_ids_to_mark = list(mark_replayed_dlq_ids) if mark_replayed_dlq_ids is not None else []

        accepted_new = 0
        duplicates_skipped = 0
        dlq_late_dropped = 0
        late_folded = 0
        correction_deltas_emitted = 0

        # Snapshot watermark state before tx in case of rollback
        saved_max_ts = self.aggregator.max_event_ts_ms
        saved_wm_ts = self.aggregator.watermark_ts_ms

        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            for bad in malformed_dlq:
                self._persist_dlq(conn, bad)

            last_ingest_ts = 0
            for ev in accepted_events:
                if ev.ingest_ts_ms > last_ingest_ts:
                    last_ingest_ts = ev.ingest_ts_ms
                outcome, n_deltas = self._process_single_event_in_tx(
                    conn,
                    ev,
                    source_origin=source_origin,
                    bypass_watermark_drop=bypass_watermark_drop,
                )
                correction_deltas_emitted += n_deltas
                if outcome == "ACCEPTED_ON_TIME":
                    accepted_new += 1
                elif outcome == "ACCEPTED_LATE":
                    accepted_new += 1
                    late_folded += 1
                elif outcome == "DUPLICATE":
                    duplicates_skipped += 1
                elif outcome == "LATE_DROPPED":
                    dlq_late_dropped += 1

            if source_origin == "dlq_replay":
                for did in dlq_ids_to_mark:
                    conn.execute("UPDATE dlq_events SET replayed = 1 WHERE dlq_id = ?", (did,))
                for ev in accepted_events:
                    conn.execute(
                        "UPDATE dlq_events SET replayed = 1 WHERE observed_event_id = ?",
                        (ev.event_id,),
                    )

            conn.execute(
                """
                INSERT INTO pipeline_watermarks (
                    stream_name, max_event_ts_ms, watermark_ts_ms,
                    watermark_delay_ms, allowed_lateness_ms, updated_at_ms
                ) VALUES ('default', ?, ?, ?, ?, ?)
                ON CONFLICT(stream_name) DO UPDATE SET
                    max_event_ts_ms = MAX(pipeline_watermarks.max_event_ts_ms, excluded.max_event_ts_ms),
                    watermark_ts_ms = MAX(pipeline_watermarks.watermark_ts_ms, excluded.watermark_ts_ms),
                    updated_at_ms = excluded.updated_at_ms
                """,
                (
                    self.aggregator.max_event_ts_ms,
                    self.aggregator.watermark_ts_ms,
                    self.watermark_delay_ms,
                    self.allowed_lateness_ms,
                    last_ingest_ts,
                ),
            )
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            self.aggregator.max_event_ts_ms = saved_max_ts
            self.aggregator.watermark_ts_ms = saved_wm_ts
            raise
        finally:
            conn.close()

        return SinkBatchResult(
            total_raw=len(raw_list),
            accepted_new=accepted_new,
            duplicates_skipped=duplicates_skipped,
            dlq_malformed=len(malformed_dlq),
            dlq_late_dropped=dlq_late_dropped,
            late_folded=late_folded,
            correction_deltas_emitted=correction_deltas_emitted,
            watermark_ts_ms=self.aggregator.watermark_ts_ms,
        )

    def replay_dlq_batch(
        self,
        patched_events: Iterable[dict[str, Any] | str],
        source_dlq_ids: Iterable[str] | None = None,
        bypass_watermark_drop: bool = True,
    ) -> SinkBatchResult:
        """Atomically & idempotently replay patched DLQ payloads and mark source DLQ rows replayed."""
        return self.ingest_raw_batch(
            patched_events,
            source_origin="dlq_replay",
            bypass_watermark_drop=bypass_watermark_drop,
            mark_replayed_dlq_ids=source_dlq_ids,
        )

    def get_hourly_metrics(self, partition_hour: str | None = None) -> list[HourlyPostMetrics]:
        conn = self._connect()
        try:
            if partition_hour is None:
                rows = conn.execute(
                    "SELECT * FROM hourly_post_metrics ORDER BY partition_hour, post_id"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM hourly_post_metrics WHERE partition_hour = ? ORDER BY post_id",
                    (partition_hour,),
                ).fetchall()
        finally:
            conn.close()
        return [
            HourlyPostMetrics(
                partition_hour=r["partition_hour"],
                post_id=r["post_id"],
                author_id=r["author_id"],
                content_category=r["content_category"],
                impression_count=int(r["impression_count"]),
                like_count=int(r["like_count"]),
                unlike_count=int(r["unlike_count"]),
                net_likes=int(r["net_likes"]),
                comment_count=int(r["comment_count"]),
                share_count=int(r["share_count"]),
                total_dwell_ms=int(r["total_dwell_ms"]),
                accepted_event_count=int(r["accepted_event_count"]),
                late_event_count=int(r["late_event_count"]),
                score_pts=int(r["score_pts"]),
                window_revision=int(r["window_revision"]),
            )
            for r in rows
        ]

    def get_hourly_trending(self, partition_hour: str, top_k: int = 10) -> list[TrendingEntry]:
        return sort_trending_metrics(self.get_hourly_metrics(partition_hour), top_k=top_k)

    def get_dlq_records(self, error_code: str | None = None) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            if error_code is None:
                rows = conn.execute(
                    "SELECT * FROM dlq_events ORDER BY ingest_ts_ms ASC, dlq_id ASC"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM dlq_events WHERE error_code = ? ORDER BY ingest_ts_ms ASC, dlq_id ASC",
                    (error_code,),
                ).fetchall()
        finally:
            conn.close()
        return [dict(r) for r in rows]

    def get_correction_deltas(self, partition_hour: str | None = None) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            if partition_hour is None:
                rows = conn.execute(
                    "SELECT * FROM correction_deltas ORDER BY partition_hour ASC, post_id ASC, delta_id ASC"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM correction_deltas WHERE partition_hour = ? ORDER BY post_id ASC, delta_id ASC",
                    (partition_hour,),
                ).fetchall()
        finally:
            conn.close()
        return [dict(r) for r in rows]

    def get_reaction_state(self, user_id: str, post_id: str) -> bool:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT is_liked FROM user_post_reaction_state WHERE user_id = ? AND post_id = ?",
                (user_id, post_id),
            ).fetchone()
            return bool(row["is_liked"]) if row is not None else False
        finally:
            conn.close()

    def get_accepted_event_count(self, partition_hour: str | None = None) -> int:
        conn = self._connect()
        try:
            if partition_hour is None:
                return int(conn.execute("SELECT COUNT(*) FROM accepted_events").fetchone()[0])
            return int(
                conn.execute(
                    "SELECT COUNT(*) FROM accepted_events WHERE partition_hour = ?",
                    (partition_hour,),
                ).fetchone()[0]
            )
        finally:
            conn.close()

    def get_journal_mode(self) -> str:
        conn = self._connect()
        try:
            return str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
        finally:
            conn.close()
