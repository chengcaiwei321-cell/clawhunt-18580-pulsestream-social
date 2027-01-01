"""M4 Checkpoint: Atomic partition backfill, lineage reconciliation & 12h/SystemRandom E2E audit."""

from pathlib import Path

from tests.test_outputs import (
    test_e2e_12h_pipeline_sla_and_systemrandom_out_of_order_anticheat as _run_e2e,
    test_m4_atomic_partition_backfill_lineage_and_zero_discrepancy_reconciliation as _run_m4,
)


def test_checkpoint_m4_atomic_backfill_and_reconciliation(tmp_path: Path) -> None:
    _run_m4(tmp_path)


def test_checkpoint_m4_e2e_sla_and_systemrandom(tmp_path: Path) -> None:
    _run_e2e(tmp_path)
