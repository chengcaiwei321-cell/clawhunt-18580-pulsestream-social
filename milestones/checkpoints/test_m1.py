"""M1 Checkpoint: v1 regression compatibility + v1/v2 multi-version schema registry & DLQ isolation."""

from pathlib import Path

from tests.test_outputs import (
    test_m1_schema_registry_v1_v2_and_dlq_isolation as _run_m1,
    test_v1_clean_event_ingestion_regression as _run_v1_regression,
)


def test_checkpoint_m1_v1_regression_intact(tmp_path: Path) -> None:
    _run_v1_regression(tmp_path)


def test_checkpoint_m1_schema_registry_and_dlq(tmp_path: Path) -> None:
    _run_m1(tmp_path)
