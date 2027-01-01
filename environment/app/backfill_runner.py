"""Legacy stub for M4 atomic partition backfill & offline reconciliation (baseline environment/app)."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Iterable, Sequence

from .models import BackfillReport, CanonicalEvent, HourlyPostMetrics, ReconciliationReport
from .schema_registry import SchemaRegistry


class BackfillRunner:
    """Stub backfill runner — must be implemented in M4."""

    def __init__(
        self,
        db_path: str | Path,
        schema_registry: SchemaRegistry | None = None,
    ) -> None:
        self.db_path = Path(db_path)
        self.registry = schema_registry or SchemaRegistry()

    def compute_partition_checksum(self, partitions: Sequence[str] | None = None) -> str:
        raise NotImplementedError("M4 not implemented: compute_partition_checksum missing")

    def recompute_metrics_offline(
        self,
        events: Iterable[CanonicalEvent],
        target_partitions: set[str] | None = None,
        prior_reaction_events: Iterable[CanonicalEvent] | None = None,
    ) -> dict[tuple[str, str], HourlyPostMetrics]:
        raise NotImplementedError("M4 not implemented: recompute_metrics_offline missing")

    def reconcile_partitions(
        self,
        partitions: Sequence[str] | None = None,
    ) -> ReconciliationReport:
        raise NotImplementedError("M4 not implemented: reconcile_partitions missing")

    def backfill_partitions(
        self,
        target_partitions: Sequence[str],
        raw_source_events: Iterable[dict[str, Any] | str],
        run_id: str | None = None,
        inject_fault_stage: str | None = None,
    ) -> BackfillReport:
        raise NotImplementedError("M4 not implemented: atomic backfill_partitions missing")

    def list_backfill_runs(self) -> list[dict[str, Any]]:
        raise NotImplementedError("M4 not implemented: backfill lineage tracking missing")
