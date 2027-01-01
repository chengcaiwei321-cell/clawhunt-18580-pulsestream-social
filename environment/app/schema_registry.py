"""Legacy v1-only social engagement parser (baseline environment/app).

Known legacy limitations to refactor in M1:
  - Rejects v2 schema payloads and crashes on unknown extension fields.
  - Raises unhandled exceptions on malformed JSON, missing fields, invalid types,
    corrupt timestamps, or future clock skew instead of isolating to a traceable DLQ.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Iterable

from .models import (
    VALID_EVENT_TYPES,
    CanonicalEvent,
    DeadLetterRecord,
    compute_payload_hash,
    epoch_ms_to_partition_hour,
)


def parse_v1_event(raw: dict[str, Any], default_ingest_ts_ms: int | None = None) -> CanonicalEvent:
    """Parse a clean legacy v1 social engagement event dictionary."""
    if not isinstance(raw, dict):
        raise TypeError("Legacy v1 parser expects a dict payload")

    version = raw.get("schema_version", "v1")
    if version != "v1":
        raise ValueError(f"Unsupported schema_version in legacy v1 parser: {version!r}")

    event_id = str(raw["event_id"])
    event_type = str(raw["event_type"])
    if event_type not in VALID_EVENT_TYPES:
        raise ValueError(f"Unknown event_type: {event_type!r}")

    post_id = str(raw["post_id"])
    author_id = str(raw["author_id"])
    user_id = str(raw["user_id"])
    event_ts_ms = int(raw["event_ts_ms"])
    ingest_ts_ms = int(raw.get("ingest_ts_ms", default_ingest_ts_ms or event_ts_ms))

    payload_hash = compute_payload_hash(
        event_id=event_id,
        schema_version="v1",
        event_type=event_type,
        post_id=post_id,
        author_id=author_id,
        user_id=user_id,
        event_ts_ms=event_ts_ms,
        client_platform="unknown",
        content_category="unknown",
        traffic_source="unknown",
        dwell_ms=0,
        session_id="",
        country_code="ZZ",
    )
    return CanonicalEvent(
        event_id=event_id,
        schema_version="v1",
        event_type=event_type,
        post_id=post_id,
        author_id=author_id,
        user_id=user_id,
        event_ts_ms=event_ts_ms,
        ingest_ts_ms=ingest_ts_ms,
        partition_hour=epoch_ms_to_partition_hour(event_ts_ms),
        client_platform="unknown",
        content_category="unknown",
        traffic_source="unknown",
        dwell_ms=0,
        session_id="",
        country_code="ZZ",
        payload_hash=payload_hash,
        raw_extras={},
    )


class SchemaRegistry:
    """Fragile legacy v1-only parser without v2 compatibility or DLQ isolation."""

    def __init__(self) -> None:
        self._v1_accepted = 0

    def parse_and_validate(
        self,
        raw_record: dict[str, Any] | str,
        default_ingest_ts_ms: int | None = None,
    ) -> tuple[CanonicalEvent | None, DeadLetterRecord | None]:
        if not isinstance(raw_record, dict):
            raise TypeError("Legacy SchemaRegistry cannot parse non-dict payloads")
        ev = parse_v1_event(raw_record, default_ingest_ts_ms=default_ingest_ts_ms)
        self._v1_accepted += 1
        return ev, None

    def ingest_batch(
        self,
        raw_events: Iterable[dict[str, Any] | str],
        default_ingest_ts_ms: int | None = None,
    ) -> tuple[list[CanonicalEvent], list[DeadLetterRecord]]:
        accepted: list[CanonicalEvent] = []
        for raw in raw_events:
            ev, _ = self.parse_and_validate(raw, default_ingest_ts_ms=default_ingest_ts_ms)
            if ev is not None:
                accepted.append(ev)
        return accepted, []

    def get_dlq_records(self, error_code: str | None = None) -> list[DeadLetterRecord]:
        raise NotImplementedError("M1 not implemented: traceable DLQ isolation missing")

    def export_dlq_jsonl(self, path: str | Path) -> int:
        raise NotImplementedError("M1 not implemented: DLQ export missing")

    def get_stats(self) -> dict[str, Any]:
        return {
            "v1_accepted": self._v1_accepted,
            "v2_accepted": 0,
            "dlq_total": 0,
            "dlq_by_error_code": {},
        }
