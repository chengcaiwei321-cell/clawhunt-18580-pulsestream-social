"""Legacy non-idempotent append-only SQLite sink (baseline environment/app).

Known legacy limitations to refactor in M3:
  - Uses default DELETE journal mode instead of WAL.
  - Lacks UNIQUE(event_id) constraint: duplicate deliveries and retries double-count metrics.
  - Lacks event-time (user_id, post_id) reaction state machine for like/unlike cancellations.
  - Lacks persistent dlq_events, correction_deltas, user_post_reaction_state, and watermark state.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any, Iterable

from .models import (
    DEFAULT_ALLOWED_LATENESS_MS,
    DEFAULT_WATERMARK_DELAY_MS,
    HourlyPostMetrics,
    SinkBatchResult,
    TrendingEntry,
    compute_score_pts,
    resolve_content_category,
    sort_trending_metrics,
)
from .schema_registry import SchemaRegistry
from .watermark_window import WatermarkWindowAggregator


class IdempotentSink:
    """Fragile legacy non-idempotent append-only SQLite sink."""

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
        self._init_legacy_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path))
        conn.row_factory = sqlite3.Row
        return conn

    def _init_legacy_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS accepted_events (
                    seq_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_id TEXT NOT NULL,
                    schema_version TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    post_id TEXT NOT NULL,
                    author_id TEXT NOT NULL,
                    user_id TEXT NOT NULL,
                    event_ts_ms INTEGER NOT NULL,
                    ingest_ts_ms INTEGER NOT NULL,
                    partition_hour TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS hourly_post_metrics (
                    partition_hour TEXT NOT NULL,
                    post_id TEXT NOT NULL,
                    author_id TEXT NOT NULL,
                    content_category TEXT NOT NULL,
                    impression_count INTEGER NOT NULL,
                    like_count INTEGER NOT NULL,
                    unlike_count INTEGER NOT NULL,
                    net_likes INTEGER NOT NULL,
                    comment_count INTEGER NOT NULL,
                    share_count INTEGER NOT NULL,
                    total_dwell_ms INTEGER NOT NULL,
                    accepted_event_count INTEGER NOT NULL,
                    late_event_count INTEGER NOT NULL,
                    score_pts INTEGER NOT NULL,
                    window_revision INTEGER NOT NULL,
                    PRIMARY KEY (partition_hour, post_id)
                );
                """
            )

    def ingest_raw_batch(
        self,
        raw_events: Iterable[dict[str, Any] | str],
        source_origin: str = "stream",
    ) -> SinkBatchResult:
        raw_list = list(raw_events)
        accepted, _ = self.registry.ingest_batch(raw_list)
        inserted = 0
        dropped = 0
        with self._connect() as conn:
            for ev in accepted:
                decision = self.aggregator.evaluate_event_timing(ev)
                if decision.status == "LATE_DROPPED":
                    dropped += 1
                    continue

                # Legacy bug: blind append without UNIQUE(event_id) or reaction state machine
                conn.execute(
                    """
                    INSERT INTO accepted_events (
                        event_id, schema_version, event_type, post_id, author_id,
                        user_id, event_ts_ms, ingest_ts_ms, partition_hour
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                    ),
                )
                row = conn.execute(
                    "SELECT * FROM hourly_post_metrics WHERE partition_hour = ? AND post_id = ?",
                    (ev.partition_hour, ev.post_id),
                ).fetchone()
                if row is None:
                    imp = 1 if ev.event_type == "impression" else 0
                    lik = 1 if ev.event_type == "like" else 0
                    unl = 1 if ev.event_type == "unlike" else 0
                    com = 1 if ev.event_type == "comment" else 0
                    shr = 1 if ev.event_type == "share" else 0
                    cat = ev.content_category
                    dwell = ev.dwell_ms
                    cnt = 1
                else:
                    imp = row["impression_count"] + (1 if ev.event_type == "impression" else 0)
                    lik = row["like_count"] + (1 if ev.event_type == "like" else 0)
                    unl = row["unlike_count"] + (1 if ev.event_type == "unlike" else 0)
                    com = row["comment_count"] + (1 if ev.event_type == "comment" else 0)
                    shr = row["share_count"] + (1 if ev.event_type == "share" else 0)
                    cat = resolve_content_category(row["content_category"], ev.content_category)
                    dwell = row["total_dwell_ms"] + ev.dwell_ms
                    cnt = row["accepted_event_count"] + 1

                net_l = lik - unl
                score = compute_score_pts(imp, lik, unl, com, shr)
                conn.execute(
                    """
                    INSERT OR REPLACE INTO hourly_post_metrics (
                        partition_hour, post_id, author_id, content_category,
                        impression_count, like_count, unlike_count, net_likes,
                        comment_count, share_count, total_dwell_ms,
                        accepted_event_count, late_event_count, score_pts, window_revision
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, 1)
                    """,
                    (
                        ev.partition_hour,
                        ev.post_id,
                        ev.author_id,
                        cat,
                        imp,
                        lik,
                        unl,
                        net_l,
                        com,
                        shr,
                        dwell,
                        cnt,
                        score,
                    ),
                )
                inserted += 1

        return SinkBatchResult(
            total_raw=len(raw_list),
            accepted_new=inserted,
            duplicates_skipped=0,
            dlq_malformed=0,
            dlq_late_dropped=dropped,
            late_folded=0,
            correction_deltas_emitted=0,
            watermark_ts_ms=self.aggregator.watermark_ts_ms,
        )

    def replay_dlq_batch(
        self,
        patched_events: Iterable[dict[str, Any] | str],
        source_dlq_ids: Iterable[str] | None = None,
    ) -> SinkBatchResult:
        raise NotImplementedError("M3 not implemented: idempotent DLQ replay missing")

    def get_hourly_metrics(self, partition_hour: str | None = None) -> list[HourlyPostMetrics]:
        with self._connect() as conn:
            if partition_hour is None:
                rows = conn.execute(
                    "SELECT * FROM hourly_post_metrics ORDER BY partition_hour, post_id"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM hourly_post_metrics WHERE partition_hour = ? ORDER BY post_id",
                    (partition_hour,),
                ).fetchall()
        return [
            HourlyPostMetrics(
                partition_hour=r["partition_hour"],
                post_id=r["post_id"],
                author_id=r["author_id"],
                content_category=r["content_category"],
                impression_count=r["impression_count"],
                like_count=r["like_count"],
                unlike_count=r["unlike_count"],
                net_likes=r["net_likes"],
                comment_count=r["comment_count"],
                share_count=r["share_count"],
                total_dwell_ms=r["total_dwell_ms"],
                accepted_event_count=r["accepted_event_count"],
                late_event_count=r["late_event_count"],
                score_pts=r["score_pts"],
                window_revision=r["window_revision"],
            )
            for r in rows
        ]

    def get_hourly_trending(self, partition_hour: str, top_k: int = 10) -> list[TrendingEntry]:
        return sort_trending_metrics(self.get_hourly_metrics(partition_hour), top_k=top_k)

    def get_dlq_records(self, error_code: str | None = None) -> list[dict[str, Any]]:
        raise NotImplementedError("M3 not implemented: persistent dlq_events table missing")

    def get_correction_deltas(self, partition_hour: str | None = None) -> list[dict[str, Any]]:
        raise NotImplementedError("M3 not implemented: persistent correction_deltas table missing")

    def get_reaction_state(self, user_id: str, post_id: str) -> bool:
        raise NotImplementedError("M3 not implemented: reaction state machine missing")

    def get_journal_mode(self) -> str:
        with self._connect() as conn:
            return str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
