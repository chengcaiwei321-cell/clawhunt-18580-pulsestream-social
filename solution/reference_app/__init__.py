"""PulseStream-Social refactored reference pipeline package (solution/reference_app)."""

from .backfill_runner import BackfillRunner
from .idempotent_sink import IdempotentSink, compute_reaction_effective_deltas
from .models import (
    BASE_EPOCH_MS,
    DEFAULT_ALLOWED_LATENESS_MS,
    DEFAULT_SEED,
    DEFAULT_WATERMARK_DELAY_MS,
    HOUR_MS,
    BackfillReport,
    CanonicalEvent,
    CorrectionDelta,
    DeadLetterRecord,
    HourlyPostMetrics,
    ReconciliationReport,
    SinkBatchResult,
    TrendingEntry,
    WindowDecision,
    compute_metrics_checksum,
    compute_payload_hash,
    compute_score_pts,
    epoch_ms_to_partition_hour,
    partition_hour_to_bounds_ms,
)
from .replay_gen import (
    build_social_catalog,
    generate_clean_v1_stream,
    generate_dynamic_random_stream,
    generate_social_workload,
)
from .schema_registry import SchemaRegistry, parse_v1_event
from .watermark_window import WatermarkWindowAggregator

__all__ = [
    "BASE_EPOCH_MS",
    "DEFAULT_ALLOWED_LATENESS_MS",
    "DEFAULT_SEED",
    "DEFAULT_WATERMARK_DELAY_MS",
    "HOUR_MS",
    "BackfillReport",
    "BackfillRunner",
    "CanonicalEvent",
    "CorrectionDelta",
    "DeadLetterRecord",
    "HourlyPostMetrics",
    "IdempotentSink",
    "ReconciliationReport",
    "SchemaRegistry",
    "SinkBatchResult",
    "TrendingEntry",
    "WatermarkWindowAggregator",
    "WindowDecision",
    "build_social_catalog",
    "compute_metrics_checksum",
    "compute_payload_hash",
    "compute_reaction_effective_deltas",
    "compute_score_pts",
    "epoch_ms_to_partition_hour",
    "generate_clean_v1_stream",
    "generate_dynamic_random_stream",
    "generate_social_workload",
    "parse_v1_event",
    "partition_hour_to_bounds_ms",
]
