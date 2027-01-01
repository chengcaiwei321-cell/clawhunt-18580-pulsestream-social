"""M2 Checkpoint: Event-time watermark tracker, allowed-lateness folding & correction deltas."""

from tests.test_outputs import (
    test_m2_watermark_allowed_lateness_and_trending_corrections as _run_m2,
)


def test_checkpoint_m2_watermark_window_and_corrections() -> None:
    _run_m2()
