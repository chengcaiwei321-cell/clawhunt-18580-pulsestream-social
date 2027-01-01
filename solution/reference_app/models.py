"""Shared domain contracts, constants, and canonical data models for PulseStream-Social (#18580 / #09567)."""

from __future__ import annotations

import datetime
import hashlib
import json
from dataclasses import dataclass, field
from typing import Any, Iterable

DEFAULT_SEED = 202618580
HOUR_MS = 3_600_000
BASE_EPOCH_MS = 1_775_952_000_000  # 2026-04-12T00:00:00Z
DEFAULT_WATERMARK_DELAY_MS = 300_000  # 5 minutes bounded out-of-orderness
DEFAULT_ALLOWED_LATENESS_MS = 3 * HOUR_MS  # 3 hours mobile weak-network correction window
MAX_FUTURE_SKEW_MS = 300_000  # 5 minutes max client clock ahead of ingest
MAX_DWELL_MS = 86_400_000  # 24 hours ceiling for dwell_ms

VALID_EVENT_TYPES = frozenset({"impression", "like", "unlike", "comment", "share"})
VALID_SCHEMA_VERSIONS = frozenset({"v1", "v2"})
VALID_PLATFORMS = frozenset({"ios", "android", "web", "miniapp"})
VALID_CATEGORIES = frozenset({"short_video", "photo_post", "live_clip", "article", "audio_note"})
VALID_TRAFFIC_SOURCES = frozenset(
    {"for_you", "following", "search", "share_link", "notification", "unknown"}
)

SCORE_WEIGHTS: dict[str, int] = {
    "impression": 1,
    "like": 10,
    "unlike": -10,
    "comment": 25,
    "share": 40,
}


def epoch_ms_to_partition_hour(ts_ms: int) -> str:
    """Convert UTC epoch milliseconds to canonical hourly partition key 'YYYY-MM-DDTHH'."""
    dt = datetime.datetime.fromtimestamp(ts_ms / 1000.0, tz=datetime.timezone.utc)
    return dt.strftime("%Y-%m-%dT%H")


def partition_hour_to_bounds_ms(partition_hour: str) -> tuple[int, int]:
    """Return [start_ms, end_ms) UTC epoch millisecond bounds for a partition key 'YYYY-MM-DDTHH'."""
    dt = datetime.datetime.strptime(partition_hour, "%Y-%m-%dT%H").replace(
        tzinfo=datetime.timezone.utc
    )
    start_ms = int(dt.timestamp() * 1000)
    return start_ms, start_ms + HOUR_MS


def is_valid_partition_hour(partition_hour: str) -> bool:
    """Validate canonical hourly partition key format 'YYYY-MM-DDTHH'."""
    if not isinstance(partition_hour, str) or len(partition_hour) != 13:
        return False
    try:
        start_ms, _ = partition_hour_to_bounds_ms(partition_hour)
        return epoch_ms_to_partition_hour(start_ms) == partition_hour
    except ValueError:
        return False


def compute_score_pts(
    impression_count: int,
    like_count: int,
    unlike_count: int,
    comment_count: int,
    share_count: int,
) -> int:
    """Exact integer trending engagement score (zero floating-point drift across orderings)."""
    return (
        impression_count * SCORE_WEIGHTS["impression"]
        + (like_count - unlike_count) * SCORE_WEIGHTS["like"]
        + comment_count * SCORE_WEIGHTS["comment"]
        + share_count * SCORE_WEIGHTS["share"]
    )


def resolve_content_category(existing: str, incoming: str) -> str:
    """Order-independent associative resolution of content_category across mixed v1/v2 events."""
    candidates = [c for c in (existing, incoming) if c and c != "unknown"]
    if not candidates:
        return "unknown"
    return min(candidates)


def compute_payload_hash(
    *,
    event_id: str,
    schema_version: str,
    event_type: str,
    post_id: str,
    author_id: str,
    user_id: str,
    event_ts_ms: int,
    client_platform: str,
    content_category: str,
    traffic_source: str,
    dwell_ms: int,
    session_id: str,
    country_code: str,
) -> str:
    """Deterministic SHA-256 fingerprint of normalized event fields."""
    canonical = json.dumps(
        [
            event_id,
            schema_version,
            event_type,
            post_id,
            author_id,
            user_id,
            event_ts_ms,
            client_platform,
            content_category,
            traffic_source,
            dwell_ms,
            session_id,
            country_code,
        ],
        separators=(",", ":"),
        ensure_ascii=True,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class CanonicalEvent:
    """Validated, schema-normalized social engagement event (v1 or v2)."""

    event_id: str
    schema_version: str
    event_type: str
    post_id: str
    author_id: str
    user_id: str
    event_ts_ms: int
    ingest_ts_ms: int
    partition_hour: str
    client_platform: str = "unknown"
    content_category: str = "unknown"
    traffic_source: str = "unknown"
    dwell_ms: int = 0
    session_id: str = ""
    country_code: str = "ZZ"
    payload_hash: str = ""
    raw_extras: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class DeadLetterRecord:
    """Traceable Dead-Letter Queue (DLQ) entry for malformed or beyond-watermark records."""

    dlq_id: str
    raw_payload: str
    error_code: str
    error_detail: str
    source_stage: str
    observed_event_id: str | None
    observed_schema_version: str | None
    ingest_ts_ms: int
    replayed: bool = False


@dataclass(frozen=True)
class WindowDecision:
    """Watermark evaluation verdict for an incoming canonical event."""

    status: str  # "ON_TIME" | "LATE_ALLOWED" | "LATE_DROPPED"
    partition_hour: str
    watermark_before_ms: int
    watermark_after_ms: int
    lateness_ms: int
    dlq_record: DeadLetterRecord | None = None


@dataclass
class HourlyPostMetrics:
    """Aggregated hourly engagement metrics per (partition_hour, post_id)."""

    partition_hour: str
    post_id: str
    author_id: str
    content_category: str = "unknown"
    impression_count: int = 0
    like_count: int = 0
    unlike_count: int = 0
    net_likes: int = 0
    comment_count: int = 0
    share_count: int = 0
    total_dwell_ms: int = 0
    accepted_event_count: int = 0
    late_event_count: int = 0
    score_pts: int = 0
    window_revision: int = 1

    def business_tuple(self) -> tuple[Any, ...]:
        """Order-independent canonical business metrics tuple for checksum & reconciliation."""
        return (
            self.partition_hour,
            self.post_id,
            self.author_id,
            self.content_category,
            self.impression_count,
            self.like_count,
            self.unlike_count,
            self.net_likes,
            self.comment_count,
            self.share_count,
            self.total_dwell_ms,
            self.accepted_event_count,
            self.score_pts,
        )


@dataclass(frozen=True)
class CorrectionDelta:
    """Emitted when a late event or reaction-state recalculation corrects an hourly window."""

    delta_id: str
    event_id: str
    partition_hour: str
    post_id: str
    reason: str  # "LATE_EVENT_FOLDED" | "REACTION_STATE_RECALC"
    watermark_ts_ms: int
    event_ts_ms: int
    lateness_ms: int
    impression_delta: int = 0
    like_delta: int = 0
    unlike_delta: int = 0
    net_likes_delta: int = 0
    comment_delta: int = 0
    share_delta: int = 0
    dwell_ms_delta: int = 0
    score_pts_delta: int = 0
    new_revision: int = 1


@dataclass(frozen=True)
class TrendingEntry:
    """Deterministic hourly trending leaderboard entry."""

    rank: int
    partition_hour: str
    post_id: str
    author_id: str
    score_pts: int
    net_likes: int
    impression_count: int
    comment_count: int
    share_count: int


@dataclass(frozen=True)
class SinkBatchResult:
    """Summary of an idempotent sink ingestion or DLQ replay batch."""

    total_raw: int
    accepted_new: int
    duplicates_skipped: int
    dlq_malformed: int
    dlq_late_dropped: int
    late_folded: int
    correction_deltas_emitted: int
    watermark_ts_ms: int


@dataclass(frozen=True)
class BackfillReport:
    """Lineage and integrity report for an atomic partition backfill execution."""

    run_id: str
    target_partitions: list[str]
    status: str  # "COMMITTED" | "ROLLED_BACK"
    events_scanned: int
    events_accepted: int
    events_dlq: int
    late_recovered_count: int
    duplicates_skipped: int
    rows_replaced: int
    before_checksum: str
    after_checksum: str
    discrepancy_count: int


@dataclass(frozen=True)
class ReconciliationReport:
    """Streaming-vs-offline partition reconciliation report."""

    partitions_checked: list[str]
    posts_checked: int
    discrepancy_count: int
    discrepancies: list[dict[str, Any]]
    streaming_checksum: str
    offline_checksum: str
    is_consistent: bool


def compute_metrics_checksum(rows: Iterable[HourlyPostMetrics]) -> str:
    """Deterministic SHA-256 checksum over canonical sorted business metric rows."""
    sorted_rows = sorted(rows, key=lambda r: (r.partition_hour, r.post_id))
    payload = [list(r.business_tuple()) for r in sorted_rows]
    encoded = json.dumps(payload, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def sort_trending_metrics(
    metrics: Iterable[HourlyPostMetrics], top_k: int = 10
) -> list[TrendingEntry]:
    """Deterministic hourly trending leaderboard ordering with strict tie-breakers."""
    ranked = sorted(
        metrics,
        key=lambda m: (
            -m.score_pts,
            -m.net_likes,
            -m.share_count,
            -m.comment_count,
            -m.impression_count,
            m.post_id,
        ),
    )
    entries: list[TrendingEntry] = []
    for idx, m in enumerate(ranked[:top_k], start=1):
        entries.append(
            TrendingEntry(
                rank=idx,
                partition_hour=m.partition_hour,
                post_id=m.post_id,
                author_id=m.author_id,
                score_pts=m.score_pts,
                net_likes=m.net_likes,
                impression_count=m.impression_count,
                comment_count=m.comment_count,
                share_count=m.share_count,
            )
        )
    return entries
