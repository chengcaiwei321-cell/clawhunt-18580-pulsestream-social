"""Legacy fragile hourly window aggregator without allowed-lateness corrections (baseline environment/app).

Known legacy limitations to refactor in M2:
  - Silently drops every late mobile event whose window end is behind current watermark
    (ignores allowed_lateness_ms), distorting hourly trending rankings.
  - Emits zero CorrectionDelta records and fails to route beyond-watermark stragglers to DLQ.
"""

from __future__ import annotations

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


class WatermarkWindowAggregator:
    """Fragile legacy tumbling-window aggregator that drops all late events silently."""

    def __init__(
        self,
        watermark_delay_ms: int = DEFAULT_WATERMARK_DELAY_MS,
        allowed_lateness_ms: int = DEFAULT_ALLOWED_LATENESS_MS,
        initial_max_event_ts_ms: int = 0,
    ) -> None:
        self.watermark_delay_ms = watermark_delay_ms
        self.allowed_lateness_ms = allowed_lateness_ms
        self.max_event_ts_ms = initial_max_event_ts_ms
        self.watermark_ts_ms = max(0, initial_max_event_ts_ms - watermark_delay_ms)
        self._metrics: dict[tuple[str, str], HourlyPostMetrics] = {}

    def evaluate_event_timing(self, event: CanonicalEvent) -> WindowDecision:
        _, window_end_ms = partition_hour_to_bounds_ms(event.partition_hour)
        wm_before = self.watermark_ts_ms

        # Legacy bug: silently drops ALL events from windows behind current watermark
        if wm_before >= window_end_ms:
            return WindowDecision(
                status="LATE_DROPPED",
                partition_hour=event.partition_hour,
                watermark_before_ms=wm_before,
                watermark_after_ms=wm_before,
                lateness_ms=wm_before - window_end_ms,
                dlq_record=None,
            )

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

        if event.event_type == "impression":
            m.impression_count += 1
        elif event.event_type == "like":
            m.like_count += 1
        elif event.event_type == "unlike":
            m.unlike_count += 1
        elif event.event_type == "comment":
            m.comment_count += 1
        elif event.event_type == "share":
            m.share_count += 1

        m.net_likes = m.like_count - m.unlike_count
        m.total_dwell_ms += event.dwell_ms
        m.accepted_event_count += 1
        m.score_pts = compute_score_pts(
            m.impression_count, m.like_count, m.unlike_count, m.comment_count, m.share_count
        )
        return decision, None

    def process_raw_batch(
        self,
        raw_events: Iterable[dict[str, Any] | str],
        registry: SchemaRegistry | None = None,
    ) -> dict[str, Any]:
        reg = registry or SchemaRegistry()
        accepted, dlq = reg.ingest_batch(raw_events)
        on_time = 0
        dropped = 0
        for ev in accepted:
            dec, _ = self.ingest_event(ev)
            if dec.status == "ON_TIME":
                on_time += 1
            else:
                dropped += 1
        return {
            "accepted_events": on_time,
            "late_folded": 0,
            "late_dropped": dropped,
            "schema_dlq": len(dlq),
            "correction_deltas": 0,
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
        return []

    def get_late_dlq_records(self) -> list[DeadLetterRecord]:
        return []
