"""M1: Multi-version engagement schema registry (v1 & v2) and traceable Dead-Letter Queue (DLQ)."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any, Iterable

from .models import (
    MAX_DWELL_MS,
    MAX_FUTURE_SKEW_MS,
    VALID_CATEGORIES,
    VALID_EVENT_TYPES,
    VALID_PLATFORMS,
    VALID_SCHEMA_VERSIONS,
    VALID_TRAFFIC_SOURCES,
    CanonicalEvent,
    DeadLetterRecord,
    compute_payload_hash,
    epoch_ms_to_partition_hour,
)

CORE_KNOWN_KEYS = frozenset(
    {
        "event_id",
        "schema_version",
        "event_type",
        "post_id",
        "author_id",
        "user_id",
        "event_ts_ms",
        "ingest_ts_ms",
    }
)

V2_KNOWN_KEYS = CORE_KNOWN_KEYS | frozenset(
    {
        "client_platform",
        "content_category",
        "traffic_source",
        "dwell_ms",
        "session_id",
        "country_code",
    }
)


def _is_strict_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


def _is_non_empty_str(val: Any) -> bool:
    return isinstance(val, str) and len(val.strip()) > 0


def _serialize_raw(raw_record: Any) -> str:
    if isinstance(raw_record, str):
        return raw_record
    return json.dumps(raw_record, sort_keys=True, ensure_ascii=False, default=str)


def _make_dlq_id(
    source_stage: str,
    error_code: str,
    observed_event_id: str | None,
    ingest_ts_ms: int,
    raw_payload: str,
) -> str:
    digest = hashlib.sha256(
        f"{source_stage}|{error_code}|{observed_event_id or ''}|{ingest_ts_ms}|{raw_payload}".encode(
            "utf-8"
        )
    ).hexdigest()[:16]
    return f"DLQ-{digest}"


def parse_v1_event(raw: dict[str, Any], default_ingest_ts_ms: int | None = None) -> CanonicalEvent:
    """Backward-compatible parser for clean legacy v1 engagement payloads."""
    reg = SchemaRegistry()
    if not isinstance(raw, dict):
        raise TypeError("parse_v1_event expects a dict payload")
    ver = raw.get("schema_version", "v1")
    if ver != "v1":
        raise ValueError(f"parse_v1_event only accepts schema_version='v1', got {ver!r}")
    ev, dlq = reg.parse_and_validate(raw, default_ingest_ts_ms=default_ingest_ts_ms)
    if ev is None:
        raise ValueError(f"Invalid v1 event ({dlq.error_code if dlq else 'UNKNOWN'}): {dlq.error_detail if dlq else ''}")
    return ev


class SchemaRegistry:
    """Multi-version (v1 & v2) social engagement contract validator with traceable DLQ isolation."""

    def __init__(self) -> None:
        self._v1_accepted = 0
        self._v2_accepted = 0
        self._dlq_records: list[DeadLetterRecord] = []
        self._dlq_by_error_code: dict[str, int] = {}

    def _reject(
        self,
        *,
        raw_record: Any,
        error_code: str,
        error_detail: str,
        observed_event_id: str | None,
        observed_schema_version: str | None,
        ingest_ts_ms: int,
    ) -> tuple[None, DeadLetterRecord]:
        raw_payload = _serialize_raw(raw_record)
        rec = DeadLetterRecord(
            dlq_id=_make_dlq_id(
                "schema_registry", error_code, observed_event_id, ingest_ts_ms, raw_payload
            ),
            raw_payload=raw_payload,
            error_code=error_code,
            error_detail=error_detail,
            source_stage="schema_registry",
            observed_event_id=observed_event_id,
            observed_schema_version=observed_schema_version,
            ingest_ts_ms=ingest_ts_ms,
            replayed=False,
        )
        self._dlq_records.append(rec)
        self._dlq_by_error_code[error_code] = self._dlq_by_error_code.get(error_code, 0) + 1
        return None, rec

    def parse_and_validate(
        self,
        raw_record: dict[str, Any] | str,
        default_ingest_ts_ms: int | None = None,
    ) -> tuple[CanonicalEvent | None, DeadLetterRecord | None]:
        """Validate a raw v1/v2 event without raising; isolate invalid inputs into DLQ."""
        fallback_ingest = default_ingest_ts_ms if _is_strict_int(default_ingest_ts_ms) and (default_ingest_ts_ms or 0) > 0 else 0

        if isinstance(raw_record, str):
            try:
                parsed = json.loads(raw_record)
            except (json.JSONDecodeError, ValueError) as exc:
                return self._reject(
                    raw_record=raw_record,
                    error_code="MALFORMED_JSON",
                    error_detail=f"JSON decode failed: {exc}",
                    observed_event_id=None,
                    observed_schema_version=None,
                    ingest_ts_ms=fallback_ingest,
                )
        else:
            parsed = raw_record

        if not isinstance(parsed, dict):
            return self._reject(
                raw_record=raw_record,
                error_code="MALFORMED_RECORD",
                error_detail=f"Expected JSON object/dict, got {type(parsed).__name__}",
                observed_event_id=None,
                observed_schema_version=None,
                ingest_ts_ms=fallback_ingest,
            )

        obs_event_id = str(parsed["event_id"]).strip() if _is_non_empty_str(parsed.get("event_id")) else None
        raw_ver_present = "schema_version" in parsed
        raw_ver = parsed.get("schema_version", "v1")
        obs_ver = str(raw_ver) if raw_ver is not None else None
        raw_ing = parsed.get("ingest_ts_ms")
        obs_ingest = raw_ing if (_is_strict_int(raw_ing) and raw_ing > 0) else fallback_ingest

        # 1. Schema version check (omitted key defaults to legacy v1; explicit invalid version -> DLQ)
        if raw_ver_present:
            if not isinstance(raw_ver, str) or raw_ver not in VALID_SCHEMA_VERSIONS:
                return self._reject(
                    raw_record=raw_record,
                    error_code="UNSUPPORTED_SCHEMA_VERSION",
                    error_detail=f"Unsupported schema_version: {raw_ver!r}",
                    observed_event_id=obs_event_id,
                    observed_schema_version=obs_ver,
                    ingest_ts_ms=obs_ingest,
                )
            schema_version = raw_ver
        else:
            schema_version = "v1"

        # 2. Required core identifier fields
        for field_name in ("event_id", "post_id", "author_id", "user_id"):
            if not _is_non_empty_str(parsed.get(field_name)):
                return self._reject(
                    raw_record=raw_record,
                    error_code="MISSING_REQUIRED_FIELD",
                    error_detail=f"Field '{field_name}' must be a non-empty string",
                    observed_event_id=obs_event_id,
                    observed_schema_version=schema_version,
                    ingest_ts_ms=obs_ingest,
                )

        event_id = parsed["event_id"].strip()
        post_id = parsed["post_id"].strip()
        author_id = parsed["author_id"].strip()
        user_id = parsed["user_id"].strip()

        # 3. Event type check
        event_type = parsed.get("event_type")
        if not isinstance(event_type, str) or event_type not in VALID_EVENT_TYPES:
            return self._reject(
                raw_record=raw_record,
                error_code="INVALID_EVENT_TYPE",
                error_detail=f"Unsupported event_type: {event_type!r}",
                observed_event_id=event_id,
                observed_schema_version=schema_version,
                ingest_ts_ms=obs_ingest,
            )

        # 4. Timestamps & future clock skew guard
        event_ts_ms = parsed.get("event_ts_ms")
        if not _is_strict_int(event_ts_ms) or event_ts_ms <= 0:
            return self._reject(
                raw_record=raw_record,
                error_code="INVALID_TIMESTAMP",
                error_detail=f"Invalid event_ts_ms: {event_ts_ms!r}",
                observed_event_id=event_id,
                observed_schema_version=schema_version,
                ingest_ts_ms=obs_ingest,
            )

        if "ingest_ts_ms" in parsed:
            ingest_ts_ms = parsed["ingest_ts_ms"]
            if not _is_strict_int(ingest_ts_ms) or ingest_ts_ms <= 0:
                return self._reject(
                    raw_record=raw_record,
                    error_code="INVALID_TIMESTAMP",
                    error_detail=f"Invalid ingest_ts_ms: {ingest_ts_ms!r}",
                    observed_event_id=event_id,
                    observed_schema_version=schema_version,
                    ingest_ts_ms=fallback_ingest,
                )
        else:
            ingest_ts_ms = fallback_ingest if fallback_ingest > 0 else event_ts_ms

        if event_ts_ms > ingest_ts_ms + MAX_FUTURE_SKEW_MS:
            return self._reject(
                raw_record=raw_record,
                error_code="FUTURE_CLOCK_SKEW",
                error_detail=(
                    f"event_ts_ms ({event_ts_ms}) exceeds ingest_ts_ms ({ingest_ts_ms}) "
                    f"by {event_ts_ms - ingest_ts_ms}ms > {MAX_FUTURE_SKEW_MS}ms"
                ),
                observed_event_id=event_id,
                observed_schema_version=schema_version,
                ingest_ts_ms=ingest_ts_ms,
            )

        # 5. Version-specific contract validation
        if schema_version == "v1":
            client_platform = "unknown"
            content_category = "unknown"
            traffic_source = "unknown"
            dwell_ms = 0
            session_id = ""
            country_code = "ZZ"
            raw_extras = {k: v for k, v in parsed.items() if k not in CORE_KNOWN_KEYS}
        else:
            client_platform = parsed.get("client_platform")
            if not isinstance(client_platform, str) or client_platform not in VALID_PLATFORMS:
                return self._reject(
                    raw_record=raw_record,
                    error_code="INVALID_V2_FIELD",
                    error_detail=f"Invalid v2 client_platform: {client_platform!r}",
                    observed_event_id=event_id,
                    observed_schema_version=schema_version,
                    ingest_ts_ms=ingest_ts_ms,
                )

            content_category = parsed.get("content_category")
            if not isinstance(content_category, str) or content_category not in VALID_CATEGORIES:
                return self._reject(
                    raw_record=raw_record,
                    error_code="INVALID_V2_FIELD",
                    error_detail=f"Invalid v2 content_category: {content_category!r}",
                    observed_event_id=event_id,
                    observed_schema_version=schema_version,
                    ingest_ts_ms=ingest_ts_ms,
                )

            traffic_source = parsed.get("traffic_source", "unknown")
            if not isinstance(traffic_source, str) or traffic_source not in VALID_TRAFFIC_SOURCES:
                return self._reject(
                    raw_record=raw_record,
                    error_code="INVALID_V2_FIELD",
                    error_detail=f"Invalid v2 traffic_source: {traffic_source!r}",
                    observed_event_id=event_id,
                    observed_schema_version=schema_version,
                    ingest_ts_ms=ingest_ts_ms,
                )

            dwell_ms = parsed.get("dwell_ms")
            if not _is_strict_int(dwell_ms) or dwell_ms < 0 or dwell_ms > MAX_DWELL_MS:
                return self._reject(
                    raw_record=raw_record,
                    error_code="INVALID_V2_FIELD",
                    error_detail=f"Invalid v2 dwell_ms: {dwell_ms!r}",
                    observed_event_id=event_id,
                    observed_schema_version=schema_version,
                    ingest_ts_ms=ingest_ts_ms,
                )

            session_id_val = parsed.get("session_id")
            if not _is_non_empty_str(session_id_val):
                return self._reject(
                    raw_record=raw_record,
                    error_code="INVALID_V2_FIELD",
                    error_detail="v2 session_id must be a non-empty string",
                    observed_event_id=event_id,
                    observed_schema_version=schema_version,
                    ingest_ts_ms=ingest_ts_ms,
                )
            session_id = session_id_val.strip()

            country_code = parsed.get("country_code")
            if (
                not isinstance(country_code, str)
                or len(country_code) != 2
                or not country_code.isascii()
                or not country_code.isalpha()
                or country_code != country_code.upper()
            ):
                return self._reject(
                    raw_record=raw_record,
                    error_code="INVALID_V2_FIELD",
                    error_detail=f"Invalid v2 ISO-2 country_code: {country_code!r}",
                    observed_event_id=event_id,
                    observed_schema_version=schema_version,
                    ingest_ts_ms=ingest_ts_ms,
                )

            raw_extras = {k: v for k, v in parsed.items() if k not in V2_KNOWN_KEYS}

        try:
            partition_hour = epoch_ms_to_partition_hour(event_ts_ms)
        except (OverflowError, OSError, ValueError) as exc:
            return self._reject(
                raw_record=raw_record,
                error_code="INVALID_TIMESTAMP",
                error_detail=f"Out-of-range event_ts_ms ({event_ts_ms}): {exc}",
                observed_event_id=event_id,
                observed_schema_version=schema_version,
                ingest_ts_ms=ingest_ts_ms,
            )

        payload_hash = compute_payload_hash(
            event_id=event_id,
            schema_version=schema_version,
            event_type=event_type,
            post_id=post_id,
            author_id=author_id,
            user_id=user_id,
            event_ts_ms=event_ts_ms,
            client_platform=client_platform,
            content_category=content_category,
            traffic_source=traffic_source,
            dwell_ms=dwell_ms,
            session_id=session_id,
            country_code=country_code,
        )

        event = CanonicalEvent(
            event_id=event_id,
            schema_version=schema_version,
            event_type=event_type,
            post_id=post_id,
            author_id=author_id,
            user_id=user_id,
            event_ts_ms=event_ts_ms,
            ingest_ts_ms=ingest_ts_ms,
            partition_hour=partition_hour,
            client_platform=client_platform,
            content_category=content_category,
            traffic_source=traffic_source,
            dwell_ms=dwell_ms,
            session_id=session_id,
            country_code=country_code,
            payload_hash=payload_hash,
            raw_extras=raw_extras,
        )

        if schema_version == "v1":
            self._v1_accepted += 1
        else:
            self._v2_accepted += 1
        return event, None

    def ingest_batch(
        self,
        raw_events: Iterable[dict[str, Any] | str],
        default_ingest_ts_ms: int | None = None,
    ) -> tuple[list[CanonicalEvent], list[DeadLetterRecord]]:
        """Validate a batch of mixed v1/v2/dirty payloads without raising."""
        accepted: list[CanonicalEvent] = []
        dlq: list[DeadLetterRecord] = []
        for raw in raw_events:
            ev, bad = self.parse_and_validate(raw, default_ingest_ts_ms=default_ingest_ts_ms)
            if ev is not None:
                accepted.append(ev)
            elif bad is not None:
                dlq.append(bad)
        return accepted, dlq

    def get_dlq_records(self, error_code: str | None = None) -> list[DeadLetterRecord]:
        if error_code is None:
            return list(self._dlq_records)
        return [r for r in self._dlq_records if r.error_code == error_code]

    def export_dlq_jsonl(self, path: str | Path) -> int:
        out = Path(path)
        out.parent.mkdir(parents=True, exist_ok=True)
        with out.open("w", encoding="utf-8", newline="\n") as fh:
            for rec in self._dlq_records:
                fh.write(
                    json.dumps(
                        {
                            "dlq_id": rec.dlq_id,
                            "error_code": rec.error_code,
                            "error_detail": rec.error_detail,
                            "source_stage": rec.source_stage,
                            "observed_event_id": rec.observed_event_id,
                            "observed_schema_version": rec.observed_schema_version,
                            "ingest_ts_ms": rec.ingest_ts_ms,
                            "replayed": rec.replayed,
                            "raw_payload": rec.raw_payload,
                        },
                        ensure_ascii=False,
                    )
                    + "\n"
                )
        return len(self._dlq_records)

    def get_stats(self) -> dict[str, Any]:
        return {
            "v1_accepted": self._v1_accepted,
            "v2_accepted": self._v2_accepted,
            "dlq_total": len(self._dlq_records),
            "dlq_by_error_code": dict(self._dlq_by_error_code),
        }
