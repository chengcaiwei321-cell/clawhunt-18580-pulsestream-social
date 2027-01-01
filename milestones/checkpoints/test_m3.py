"""M3 Checkpoint: Transactional SQLite WAL sink, UNIQUE(event_id), reaction state machine & DLQ replay."""

from pathlib import Path

from tests.test_outputs import (
    test_m3_idempotent_sqlite_wal_sink_reaction_state_and_dlq_replay as _run_m3,
)


def test_checkpoint_m3_idempotent_sink_and_reaction_state(tmp_path: Path) -> None:
    _run_m3(tmp_path)
