"""M2: Event-time Watermark tracker with allowed-lateness correction windows (depends on M1)."""

from __future__ import annotations

import hashlib
import json
from typing import Any, Iterable

from .models import (
    DEFAULT_ALLOWED_LATENESS_MS,
    DEFAULT_WATERMARK_DELAY_MS,
    CanonicalEvent,
    CorrectionDelta,
    DeadLetterRecord,
    HourlyPostMetrics,
    TrendingEntry,
    WindowDecision,
    compute_score_pts,
    partition_hour_to_bounds_ms,
    resolve_content_category,
    sort_trending_metrics,
)
from .schema_registry import SchemaRegistry


def _make_late_dlq(event: CanonicalEvent, watermark_ts_ms: int, window_end_ms: int, allowed_lateness_ms: int) -> DeadLetterRecord:
    raw_payload = json.dumps(
        {
            "event_id": event.event_id,
            "schema_version": event.schema_version,
            "event_type": event.event_type,
            "post_id": event.post_id,
            "author_id": event.author_id,
            "user_id": event.user_id,
            "event_ts_ms": event.event_ts_ms,
            "ingest_ts_ms": event.ingest_ts_ms,
            "partition_hour": event.partition_hour,
            "client_platform": event.client_platform,
            "content_category": event.content_category,
            "traffic_source": event.traffic_source,
            "dwell_ms": event.dwell_ms,
            "session_id": event.session_id,
            "country_code": event.country_code,
        },
        sort_keys=True,
        ensure_ascii=True,
    )
    digest = hashlib.sha256(
        f"watermark_window|LATE_BEYOND_WATERMARK|{event.event_id}|{event.partition_hour}".encode("utf-8")
    ).hexdigest()[:16]
    return DeadLetterRecord(
        dlq_id=f"DLQ-{digest}",
        raw_payload=raw_payload,
        error_code="LATE_BEYOND_WATERMARK",
        error_detail=(
            f"partition={event.partition_hour} window_end_ms={window_end_ms} "
            f"watermark_ts_ms={watermark_ts_ms} allowed_lateness_ms={allowed_lateness_ms}"
        ),
        source_stage="watermark_window",
        observed_event_id=event.event_id,
        observed_schema_version=event.schema_version,
        ingest_ts_ms=event.ingest_ts_ms,
        replayed=False,
    )


def _make_delta_id(event_id: str, partition_hour: str, reason: str, new_revision: int) -> str:
    digest = hashlib.sha256(
        f"{event_id}|{partition_hour}|{reason}|{new_revision}".encode("utf-8")
    ).hexdigest()[:16]
    return f"DELTA-{digest}"


class WatermarkWindowAggregator:
    """Monotonic event-time watermark engine with configurable allowed-lateness corrections."""

    def __init__(
        self,
        watermark_delay_ms: int = DEFAULT_WATERMARK_DELAY_MS,
        allowed_lateness_ms: int = DEFAULT_ALLOWED_LATENESS_MS,
        initial_max_event_ts_ms: int = 0,
    ) -> None:
        if watermark_delay_ms < 0:
            raise ValueError("watermark_delay_ms must be >= 0")
        if allowed_lateness_ms < 0:
            raise ValueError("allowed_lateness_ms must be >= 0")
        self.watermark_delay_ms = watermark_delay_ms
        self.allowed_lateness_ms = allowed_lateness_ms
        self.max_event_ts_ms = max(0, initial_max_event_ts_ms)
        self.watermark_ts_ms = max(0, self.max_event_ts_ms - self.watermark_delay_ms)
        self._metrics: dict[tuple[str, str], HourlyPostMetrics] = {}
        self._correction_deltas: list[CorrectionDelta] = []
        self._late_dlq: list[DeadLetterRecord] = []

    def restore_watermark(self, max_event_ts_ms: int, watermark_ts_ms: int) -> None:
        """Restore persisted watermark state monotonically across process restarts."""
        self.max_event_ts_ms = max(self.max_event_ts_ms, max_event_ts_ms)
        self.watermark_ts_ms = max(self.watermark_ts_ms, watermark_ts_ms)

    def evaluate_event_timing(self, event: CanonicalEvent) -> WindowDecision:
        """Classify event as ON_TIME, LATE_ALLOWED, or LATE_DROPPED and advance watermark monotonically."""
        _, window_end_ms = partition_hour_to_bounds_ms(event.partition_hour)
        wm_before = self.watermark_ts_ms

        # Expired beyond allowed lateness -> quarantine to DLQ without advancing watermark
        if wm_before >= window_end_ms + self.allowed_lateness_ms:
            dlq_rec = _make_late_dlq(event, wm_before, window_end_ms, self.allowed_lateness_ms)
            self._late_dlq.append(dlq_rec)
            return WindowDecision(
                status="LATE_DROPPED",
                partition_hour=event.partition_hour,
                watermark_before_ms=wm_before,
                watermark_after_ms=wm_before,
                lateness_ms=wm_before - window_end_ms,
                dlq_record=dlq_rec,
            )

        # Late but inside allowed-lateness window -> fold & emit CorrectionDelta
        if wm_before >= window_end_ms:
            if event.event_ts_ms > self.max_event_ts_ms:
                self.max_event_ts_ms = event.event_ts_ms
                self.watermark_ts_ms = max(
                    self.watermark_ts_ms, self.max_event_ts_ms - self.watermark_delay_ms
                )
            return WindowDecision(
                status="LATE_ALLOWED",
                partition_hour=event.partition_hour,
                watermark_before_ms=wm_before,
                watermark_after_ms=self.watermark_ts_ms,
                lateness_ms=wm_before - window_end_ms,
                dlq_record=None,
            )

        # On-time event -> advance monotonic watermark
        if event.event_ts_ms > self.max_event_ts_ms:
            self.max_event_ts_ms = event.event_ts_ms
            self.watermark_ts_ms = max(
                self.watermark_ts_ms, self.max_event_ts_ms - self.watermark_delay_ms
            )
        return WindowDecision(
            status="ON_TIME",
            partition_hour=event.partition_hour,
            watermark_before_ms=wm_before,
            watermark_after_ms=self.watermark_ts_ms,
            lateness_ms=0,
            dlq_record=None,
        )

    def ingest_event(self, event: CanonicalEvent) -> tuple[WindowDecision, CorrectionDelta | None]:
        """Evaluate timing, fold event into its hourly event-time window, and emit correction delta if late."""
        decision = self.evaluate_event_timing(event)
        if decision.status == "LATE_DROPPED":
            return decision, None

        key = (event.partition_hour, event.post_id)
        m = self._metrics.get(key)
        if m is None:
            m = HourlyPostMetrics(
                partition_hour=event.partition_hour,
                post_id=event.post_id,
                author_id=event.author_id,
                content_category=event.content_category,
            )
            self._metrics[key] = m
        else:
            m.content_category = resolve_content_category(
                m.content_category, event.content_category
            )

        d_imp = 1 if event.event_type == "impression" else 0
        d_like = 1 if event.event_type == "like" else 0
        d_unlike = 1 if event.event_type == "unlike" else 0
        d_com = 1 if event.event_type == "comment" else 0
        d_shr = 1 if event.event_type == "share" else 0
        d_net = d_like - d_unlike
        d_score = compute_score_pts(d_imp, d_like, d_unlike, d_com, d_shr)

        m.impression_count += d_imp
        m.like_count += d_like
        m.unlike_count += d_unlike
        m.net_likes = m.like_count - m.unlike_count
        m.comment_count += d_com
        m.share_count += d_shr
        m.total_dwell_ms += event.dwell_ms
        m.accepted_event_count += 1
        m.score_pts = compute_score_pts(
            m.impression_count, m.like_count, m.unlike_count, m.comment_count, m.share_count
        )

        if decision.status == "LATE_ALLOWED":
            m.late_event_count += 1
            m.window_revision += 1
            delta = CorrectionDelta(
                delta_id=_make_delta_id(
                    event.event_id, event.partition_hour, "LATE_EVENT_FOLDED", m.window_revision
                ),
                event_id=event.event_id,
                partition_hour=event.partition_hour,
                post_id=event.post_id,
                reason="LATE_EVENT_FOLDED",
                watermark_ts_ms=decision.watermark_after_ms,
                event_ts_ms=event.event_ts_ms,
                lateness_ms=decision.lateness_ms,
                impression_delta=d_imp,
                like_delta=d_like,
                unlike_delta=d_unlike,
                net_likes_delta=d_net,
                comment_delta=d_com,
                share_delta=d_shr,
                dwell_ms_delta=event.dwell_ms,
                score_pts_delta=d_score,
                new_revision=m.window_revision,
            )
            self._correction_deltas.append(delta)
            return decision, delta

        return decision, None

    def process_raw_batch(
        self,
        raw_events: Iterable[dict[str, Any] | str],
        registry: SchemaRegistry | None = None,
    ) -> dict[str, Any]:
        """Validate via M1 SchemaRegistry and aggregate with M2 watermark correction windows."""
        reg = registry or SchemaRegistry()
        accepted, schema_dlq = reg.ingest_batch(raw_events)
        on_time = 0
        late_folded = 0
        late_dropped = 0
        deltas_emitted = 0

        for ev in accepted:
            decision, delta = self.ingest_event(ev)
            if decision.status == "ON_TIME":
                on_time += 1
            elif decision.status == "LATE_ALLOWED":
                late_folded += 1
                if delta is not None:
                    deltas_emitted += 1
            else:
                late_dropped += 1

        return {
            "accepted_events": on_time + late_folded,
            "on_time": on_time,
            "late_folded": late_folded,
            "late_dropped": late_dropped,
            "schema_dlq": len(schema_dlq),
            "correction_deltas": deltas_emitted,
            "watermark_ts_ms": self.watermark_ts_ms,
        }

    def get_metrics(self, partition_hour: str | None = None) -> list[HourlyPostMetrics]:
        rows = list(self._metrics.values())
        if partition_hour is not None:
            rows = [r for r in rows if r.partition_hour == partition_hour]
        return sorted(rows, key=lambda r: (r.partition_hour, r.post_id))

    def get_hourly_trending(self, partition_hour: str, top_k: int = 10) -> list[TrendingEntry]:
        return sort_trending_metrics(self.get_metrics(partition_hour), top_k=top_k)

    def get_correction_deltas(self, partition_hour: str | None = None) -> list[CorrectionDelta]:
        if partition_hour is None:
            return list(self._correction_deltas)
        return [d for d in self._correction_deltas if d.partition_hour == partition_hour]

    def get_late_dlq_records(self) -> list[DeadLetterRecord]:
        return list(self._late_dlq)
