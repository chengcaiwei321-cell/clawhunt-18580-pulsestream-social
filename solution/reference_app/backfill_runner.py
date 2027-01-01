"""M4: Atomic partition-level historical backfill runner & lineage reconciliation (depends on M1 + M2 + M3)."""

from __future__ import annotations

import datetime
import hashlib
import json
import sqlite3
from pathlib import Path
from typing import Any, Iterable, Sequence

from .idempotent_sink import SCHEMA_DDL, compute_reaction_effective_deltas
from .models import (
    BackfillReport,
    CanonicalEvent,
    HourlyPostMetrics,
    ReconciliationReport,
    compute_metrics_checksum,
    compute_score_pts,
    is_valid_partition_hour,
    resolve_content_category,
)
from .schema_registry import SchemaRegistry


def _utc_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")


class BackfillRunner:
    """Atomic partition-level backfill & full streaming-vs-offline reconciliation engine."""

    def __init__(
        self,
        db_path: str | Path,
        schema_registry: SchemaRegistry | None = None,
    ) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.registry = schema_registry or SchemaRegistry()
        conn = self._connect()
        try:
            conn.executescript(SCHEMA_DDL)
        finally:
            conn.close()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    @staticmethod
    def _row_to_metric(r: sqlite3.Row) -> HourlyPostMetrics:
        return HourlyPostMetrics(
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

    @staticmethod
    def _row_to_event(r: sqlite3.Row) -> CanonicalEvent:
        return CanonicalEvent(
            event_id=r["event_id"],
            schema_version=r["schema_version"],
            event_type=r["event_type"],
            post_id=r["post_id"],
            author_id=r["author_id"],
            user_id=r["user_id"],
            event_ts_ms=int(r["event_ts_ms"]),
            ingest_ts_ms=int(r["ingest_ts_ms"]),
            partition_hour=r["partition_hour"],
            client_platform=r["client_platform"],
            content_category=r["content_category"],
            traffic_source=r["traffic_source"],
            dwell_ms=int(r["dwell_ms"]),
            session_id=r["session_id"],
            country_code=r["country_code"],
            payload_hash=r["payload_hash"],
        )

    def _fetch_metrics_in_conn(
        self, conn: sqlite3.Connection, partitions: Sequence[str] | None = None
    ) -> list[HourlyPostMetrics]:
        if partitions is None:
            rows = conn.execute(
                "SELECT * FROM hourly_post_metrics ORDER BY partition_hour, post_id"
            ).fetchall()
        else:
            sorted_p = sorted(set(partitions))
            if not sorted_p:
                return []
            placeholders = ",".join("?" for _ in sorted_p)
            rows = conn.execute(
                f"SELECT * FROM hourly_post_metrics WHERE partition_hour IN ({placeholders}) "
                "ORDER BY partition_hour, post_id",
                sorted_p,
            ).fetchall()
        return [self._row_to_metric(r) for r in rows]

    def compute_partition_checksum(self, partitions: Sequence[str] | None = None) -> str:
        """Deterministic SHA-256 checksum over canonical business metrics for selected partitions."""
        conn = self._connect()
        try:
            rows = self._fetch_metrics_in_conn(conn, partitions)
            return compute_metrics_checksum(rows)
        finally:
            conn.close()

    def recompute_metrics_offline(
        self,
        events: Iterable[CanonicalEvent],
        target_partitions: set[str] | None = None,
        prior_reaction_events: Iterable[CanonicalEvent] | None = None,
    ) -> dict[tuple[str, str], HourlyPostMetrics]:
        """Pure stateless offline partition recomputation with exact event-time reaction state machine."""
        deduped: dict[str, CanonicalEvent] = {}
        for ev in events:
            if ev.event_id not in deduped:
                deduped[ev.event_id] = ev

        # Combine prior + current reaction events per (user_id, post_id)
        reaction_by_pair: dict[tuple[str, str], dict[str, tuple[str, str, int, str]]] = {}
        if prior_reaction_events is not None:
            for pev in prior_reaction_events:
                if pev.event_type in ("like", "unlike"):
                    pair = (pev.user_id, pev.post_id)
                    reaction_by_pair.setdefault(pair, {})[pev.event_id] = (
                        pev.event_id,
                        pev.event_type,
                        pev.event_ts_ms,
                        pev.partition_hour,
                    )
        for ev in deduped.values():
            if ev.event_type in ("like", "unlike"):
                pair = (ev.user_id, ev.post_id)
                reaction_by_pair.setdefault(pair, {})[ev.event_id] = (
                    ev.event_id,
                    ev.event_type,
                    ev.event_ts_ms,
                    ev.partition_hour,
                )

        effective_deltas: dict[str, int] = {}
        for pair_events in reaction_by_pair.values():
            deltas, _, _, _, _ = compute_reaction_effective_deltas(list(pair_events.values()))
            effective_deltas.update(deltas)

        aggregates: dict[tuple[str, str], HourlyPostMetrics] = {}
        for ev in sorted(deduped.values(), key=lambda e: (e.partition_hour, e.post_id, e.event_id)):
            if target_partitions is not None and ev.partition_hour not in target_partitions:
                continue
            key = (ev.partition_hour, ev.post_id)
            m = aggregates.get(key)
            if m is None:
                m = HourlyPostMetrics(
                    partition_hour=ev.partition_hour,
                    post_id=ev.post_id,
                    author_id=ev.author_id,
                    content_category=ev.content_category,
                )
                aggregates[key] = m
            else:
                m.content_category = resolve_content_category(
                    m.content_category, ev.content_category
                )

            m.accepted_event_count += 1
            m.total_dwell_ms += ev.dwell_ms
            if ev.event_type == "impression":
                m.impression_count += 1
            elif ev.event_type == "comment":
                m.comment_count += 1
            elif ev.event_type == "share":
                m.share_count += 1
            elif ev.event_type == "like":
                if effective_deltas.get(ev.event_id, 0) == 1:
                    m.like_count += 1
            elif ev.event_type == "unlike":
                if effective_deltas.get(ev.event_id, 0) == -1:
                    m.unlike_count += 1

        for m in aggregates.values():
            m.net_likes = m.like_count - m.unlike_count
            m.score_pts = compute_score_pts(
                m.impression_count, m.like_count, m.unlike_count, m.comment_count, m.share_count
            )
        return aggregates

    def _reconcile_in_conn(
        self, conn: sqlite3.Connection, partitions: Sequence[str] | None = None
    ) -> ReconciliationReport:
        if partitions is None:
            p_metric = {
                r[0]
                for r in conn.execute(
                    "SELECT DISTINCT partition_hour FROM hourly_post_metrics"
                ).fetchall()
            }
            p_event = {
                r[0]
                for r in conn.execute(
                    "SELECT DISTINCT partition_hour FROM accepted_events"
                ).fetchall()
            }
            checked = sorted(p_metric | p_event)
        else:
            checked = sorted(set(partitions))

        if not checked:
            empty_ck = compute_metrics_checksum([])
            return ReconciliationReport(
                partitions_checked=[],
                posts_checked=0,
                discrepancy_count=0,
                discrepancies=[],
                streaming_checksum=empty_ck,
                offline_checksum=empty_ck,
                is_consistent=True,
            )

        streaming_rows = self._fetch_metrics_in_conn(conn, checked)
        streaming_map = {(r.partition_hour, r.post_id): r for r in streaming_rows}

        placeholders = ",".join("?" for _ in checked)
        ev_rows = conn.execute(
            f"SELECT * FROM accepted_events WHERE partition_hour IN ({placeholders})",
            checked,
        ).fetchall()
        events = [self._row_to_event(r) for r in ev_rows]

        earliest_partition = checked[0]
        prior_rows = conn.execute(
            """
            SELECT * FROM accepted_events
            WHERE partition_hour < ? AND event_type IN ('like', 'unlike')
            """,
            (earliest_partition,),
        ).fetchall()
        prior_reactions = [self._row_to_event(r) for r in prior_rows]

        offline_map = self.recompute_metrics_offline(
            events=events,
            target_partitions=set(checked),
            prior_reaction_events=prior_reactions,
        )

        discrepancies: list[dict[str, Any]] = []
        all_keys = sorted(set(streaming_map.keys()) | set(offline_map.keys()))
        for key in all_keys:
            s_row = streaming_map.get(key)
            o_row = offline_map.get(key)
            if s_row is None:
                discrepancies.append(
                    {
                        "partition_hour": key[0],
                        "post_id": key[1],
                        "kind": "MISSING_IN_STREAMING",
                        "offline": o_row.business_tuple() if o_row else None,
                    }
                )
            elif o_row is None:
                discrepancies.append(
                    {
                        "partition_hour": key[0],
                        "post_id": key[1],
                        "kind": "EXTRA_IN_STREAMING",
                        "streaming": s_row.business_tuple(),
                    }
                )
            elif s_row.business_tuple() != o_row.business_tuple():
                discrepancies.append(
                    {
                        "partition_hour": key[0],
                        "post_id": key[1],
                        "kind": "METRIC_MISMATCH",
                        "streaming": s_row.business_tuple(),
                        "offline": o_row.business_tuple(),
                    }
                )

        streaming_ck = compute_metrics_checksum(streaming_rows)
        offline_ck = compute_metrics_checksum(offline_map.values())
        return ReconciliationReport(
            partitions_checked=checked,
            posts_checked=len(all_keys),
            discrepancy_count=len(discrepancies),
            discrepancies=discrepancies,
            streaming_checksum=streaming_ck,
            offline_checksum=offline_ck,
            is_consistent=(len(discrepancies) == 0 and streaming_ck == offline_ck),
        )

    def reconcile_partitions(
        self,
        partitions: Sequence[str] | None = None,
    ) -> ReconciliationReport:
        """Independently recompute offline aggregates and prove 0 discrepancy vs streaming tables."""
        conn = self._connect()
        try:
            return self._reconcile_in_conn(conn, partitions)
        finally:
            conn.close()

    def backfill_partitions(
        self,
        target_partitions: Sequence[str],
        raw_source_events: Iterable[dict[str, Any] | str],
        run_id: str | None = None,
        inject_fault_stage: str | None = None,
    ) -> BackfillReport:
        """Atomically backfill target hourly partitions with lineage tracking and zero discrepancy."""
        sorted_targets = sorted(set(target_partitions))
        if not sorted_targets:
            raise ValueError("target_partitions must not be empty")
        for p in sorted_targets:
            if not is_valid_partition_hour(p):
                raise ValueError(f"Invalid partition_hour format: {p!r}")

        target_set = set(sorted_targets)
        raw_list = list(raw_source_events)
        valid_events, dlq_records = self.registry.ingest_batch(raw_list)

        # Strict partition isolation: only events belonging to target_partitions are processed
        in_scope: dict[str, CanonicalEvent] = {}
        duplicates_skipped = 0
        for ev in valid_events:
            if ev.partition_hour not in target_set:
                continue
            if ev.event_id in in_scope:
                duplicates_skipped += 1
            else:
                in_scope[ev.event_id] = ev

        started_at = _utc_now()
        if run_id is None:
            sig = hashlib.sha256(
                f"{','.join(sorted_targets)}|{len(raw_list)}|{started_at}".encode("utf-8")
            ).hexdigest()[:12]
            run_id = f"BF-{sig}"

        conn = self._connect()
        try:
            # Idempotent replay guard for identical run_id
            prev = conn.execute(
                "SELECT * FROM backfill_runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            if prev is not None and prev["status"] == "COMMITTED":
                return BackfillReport(
                    run_id=prev["run_id"],
                    target_partitions=json.loads(prev["target_partitions_json"]),
                    status=prev["status"],
                    events_scanned=int(prev["events_scanned"]),
                    events_accepted=int(prev["events_accepted"]),
                    events_dlq=int(prev["events_dlq"]),
                    late_recovered_count=int(prev["late_recovered_count"]),
                    duplicates_skipped=int(prev["duplicates_skipped"]),
                    rows_replaced=int(prev["rows_replaced"]),
                    before_checksum=prev["before_checksum"],
                    after_checksum=prev["after_checksum"],
                    discrepancy_count=int(prev["discrepancy_count"]),
                )

            conn.execute("BEGIN IMMEDIATE")
            before_checksum = compute_metrics_checksum(
                self._fetch_metrics_in_conn(conn, sorted_targets)
            )

            # 1. Persist any malformed DLQ records discovered in source batch
            for bad in dlq_records:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO dlq_events (
                        dlq_id, raw_payload, error_code, error_detail, source_stage,
                        observed_event_id, observed_schema_version, ingest_ts_ms, replayed
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0)
                    """,
                    (
                        bad.dlq_id,
                        bad.raw_payload,
                        bad.error_code,
                        bad.error_detail,
                        "backfill_runner",
                        bad.observed_event_id,
                        bad.observed_schema_version,
                        bad.ingest_ts_ms,
                    ),
                )

            # 2. Identify existing events in target partitions to measure recovery vs duplicates
            placeholders = ",".join("?" for _ in sorted_targets)
            existing_ids = {
                r[0]
                for r in conn.execute(
                    f"SELECT event_id FROM accepted_events WHERE partition_hour IN ({placeholders})",
                    sorted_targets,
                ).fetchall()
            }

            late_recovered_count = 0
            touched_reaction_pairs: set[tuple[str, str]] = set()

            for ev in in_scope.values():
                if ev.event_id in existing_ids:
                    duplicates_skipped += 1
                    if ev.event_type in ("like", "unlike"):
                        touched_reaction_pairs.add((ev.user_id, ev.post_id))
                    continue

                init_delta = 0 if ev.event_type in ("like", "unlike") else 1
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO accepted_events (
                        event_id, schema_version, event_type, post_id, author_id, user_id,
                        event_ts_ms, ingest_ts_ms, partition_hour,
                        client_platform, content_category, traffic_source, dwell_ms,
                        session_id, country_code, payload_hash,
                        was_late, applied_effective_delta, source_origin
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, 'backfill')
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
                        init_delta,
                    ),
                )
                if cur.rowcount == 1:
                    late_recovered_count += 1
                    if ev.event_type in ("like", "unlike"):
                        touched_reaction_pairs.add((ev.user_id, ev.post_id))
                    conn.execute(
                        "UPDATE dlq_events SET replayed = 1 WHERE observed_event_id = ?",
                        (ev.event_id,),
                    )

            # Also collect any existing reaction pairs already in target_partitions
            for r in conn.execute(
                f"""
                SELECT DISTINCT user_id, post_id FROM accepted_events
                WHERE partition_hour IN ({placeholders}) AND event_type IN ('like', 'unlike')
                """,
                sorted_targets,
            ).fetchall():
                touched_reaction_pairs.add((r["user_id"], r["post_id"]))

            # 3. Recompute event-time reaction state across all touched (user_id, post_id) pairs
            cascade_partitions: set[str] = set()
            for uid, pid in sorted(touched_reaction_pairs):
                rx_rows = conn.execute(
                    """
                    SELECT event_id, event_type, event_ts_ms, partition_hour, applied_effective_delta
                    FROM accepted_events
                    WHERE user_id = ? AND post_id = ? AND event_type IN ('like', 'unlike')
                    ORDER BY event_ts_ms ASC, event_id ASC
                    """,
                    (uid, pid),
                ).fetchall()
                if not rx_rows:
                    continue
                tuples = [
                    (r["event_id"], r["event_type"], int(r["event_ts_ms"]), r["partition_hour"])
                    for r in rx_rows
                ]
                new_deltas, is_liked, last_ts, last_eid, transitions = (
                    compute_reaction_effective_deltas(tuples)
                )
                for r in rx_rows:
                    old_eff = int(r["applied_effective_delta"])
                    new_eff = new_deltas[r["event_id"]]
                    if new_eff != old_eff:
                        conn.execute(
                            "UPDATE accepted_events SET applied_effective_delta = ? WHERE event_id = ?",
                            (new_eff, r["event_id"]),
                        )
                        if r["partition_hour"] not in target_set:
                            cascade_partitions.add(r["partition_hour"])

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
                    (uid, pid, 1 if is_liked else 0, last_ts, last_eid, transitions),
                )

            # 4. Atomically rebuild hourly_post_metrics for target_partitions (+ any cascade partitions)
            rebuild_partitions = sorted(target_set | cascade_partitions)
            rb_placeholders = ",".join("?" for _ in rebuild_partitions)

            # Read prior revision counts so revisions monotonically advance on rebuild
            prior_revisions = {
                (r["partition_hour"], r["post_id"]): int(r["window_revision"])
                for r in conn.execute(
                    f"SELECT partition_hour, post_id, window_revision FROM hourly_post_metrics "
                    f"WHERE partition_hour IN ({rb_placeholders})",
                    rebuild_partitions,
                ).fetchall()
            }

            # Read authoritative events for rebuild_partitions + prior reaction history
            rb_event_rows = conn.execute(
                f"SELECT * FROM accepted_events WHERE partition_hour IN ({rb_placeholders})",
                rebuild_partitions,
            ).fetchall()
            rb_events = [self._row_to_event(r) for r in rb_event_rows]
            late_counts_by_key: dict[tuple[str, str], int] = {}
            for r in rb_event_rows:
                k = (r["partition_hour"], r["post_id"])
                late_counts_by_key[k] = late_counts_by_key.get(k, 0) + int(r["was_late"])

            earliest_rb = rebuild_partitions[0]
            prior_rx_rows = conn.execute(
                """
                SELECT * FROM accepted_events
                WHERE partition_hour < ? AND event_type IN ('like', 'unlike')
                """,
                (earliest_rb,),
            ).fetchall()
            prior_rx = [self._row_to_event(r) for r in prior_rx_rows]

            recomputed = self.recompute_metrics_offline(
                events=rb_events,
                target_partitions=set(rebuild_partitions),
                prior_reaction_events=prior_rx,
            )

            # Atomic partition swap: delete + re-insert within single BEGIN IMMEDIATE tx
            conn.execute(
                f"DELETE FROM hourly_post_metrics WHERE partition_hour IN ({rb_placeholders})",
                rebuild_partitions,
            )

            for key, m in sorted(recomputed.items()):
                prev_rev = prior_revisions.get(key, 0)
                new_rev = prev_rev + 1 if prev_rev > 0 else 1
                late_cnt = late_counts_by_key.get(key, 0)
                conn.execute(
                    """
                    INSERT INTO hourly_post_metrics (
                        partition_hour, post_id, author_id, content_category,
                        impression_count, like_count, unlike_count, net_likes,
                        comment_count, share_count, total_dwell_ms,
                        accepted_event_count, late_event_count, score_pts, window_revision
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        m.partition_hour,
                        m.post_id,
                        m.author_id,
                        m.content_category,
                        m.impression_count,
                        m.like_count,
                        m.unlike_count,
                        m.net_likes,
                        m.comment_count,
                        m.share_count,
                        m.total_dwell_ms,
                        m.accepted_event_count,
                        late_cnt,
                        m.score_pts,
                        new_rev,
                    ),
                )

            if inject_fault_stage == "before_commit":
                raise RuntimeError("Injected fault before atomic partition commit")

            # 5. Inline reconciliation gate before COMMIT
            reconcile = self._reconcile_in_conn(conn, rebuild_partitions)
            if not reconcile.is_consistent or reconcile.discrepancy_count != 0:
                raise RuntimeError(
                    f"Backfill reconciliation failed with {reconcile.discrepancy_count} discrepancies"
                )

            after_checksum = compute_metrics_checksum(
                self._fetch_metrics_in_conn(conn, sorted_targets)
            )
            finished_at = _utc_now()
            rows_replaced = len(recomputed)

            conn.execute(
                """
                INSERT INTO backfill_runs (
                    run_id, target_partitions_json, status,
                    events_scanned, events_accepted, events_dlq,
                    late_recovered_count, duplicates_skipped, rows_replaced,
                    before_checksum, after_checksum, discrepancy_count,
                    started_at_utc, finished_at_utc
                ) VALUES (?, ?, 'COMMITTED', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    json.dumps(sorted_targets),
                    len(raw_list),
                    len(in_scope),
                    len(dlq_records),
                    late_recovered_count,
                    duplicates_skipped,
                    rows_replaced,
                    before_checksum,
                    after_checksum,
                    reconcile.discrepancy_count,
                    started_at,
                    finished_at,
                ),
            )
            conn.execute("COMMIT")

            return BackfillReport(
                run_id=run_id,
                target_partitions=sorted_targets,
                status="COMMITTED",
                events_scanned=len(raw_list),
                events_accepted=len(in_scope),
                events_dlq=len(dlq_records),
                late_recovered_count=late_recovered_count,
                duplicates_skipped=duplicates_skipped,
                rows_replaced=rows_replaced,
                before_checksum=before_checksum,
                after_checksum=after_checksum,
                discrepancy_count=reconcile.discrepancy_count,
            )
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def list_backfill_runs(self) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT * FROM backfill_runs ORDER BY started_at_utc ASC, run_id ASC"
            ).fetchall()
            out = []
            for r in rows:
                item = dict(r)
                item["target_partitions"] = json.loads(item.pop("target_partitions_json"))
                out.append(item)
            return out
        finally:
            conn.close()
