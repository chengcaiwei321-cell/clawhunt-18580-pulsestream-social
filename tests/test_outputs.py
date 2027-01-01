"""Independent black-box Harbor verifier test suite for PulseStream-Social (#18580 / #09567)."""

from __future__ import annotations

import copy
import json
import random
import sqlite3
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from app.backfill_runner import BackfillRunner
from app.idempotent_sink import IdempotentSink
from app.models import (
    BASE_EPOCH_MS,
    DEFAULT_SEED,
    HOUR_MS,
    MAX_DWELL_MS,
    MAX_FUTURE_SKEW_MS,
    VALID_CATEGORIES,
    VALID_EVENT_TYPES,
    VALID_PLATFORMS,
    VALID_TRAFFIC_SOURCES,
    HourlyPostMetrics,
    compute_metrics_checksum,
    compute_score_pts,
    epoch_ms_to_partition_hour,
    partition_hour_to_bounds_ms,
    resolve_content_category,
    sort_trending_metrics,
)
from app.replay_gen import (
    build_social_catalog,
    generate_clean_v1_stream,
    generate_dynamic_random_stream,
    generate_social_workload,
)
from app.schema_registry import SchemaRegistry, parse_v1_event
from app.watermark_window import WatermarkWindowAggregator


def _independent_oracle_aggregate(
    raw_stream: list[Any],
    *,
    watermark_delay_ms: int = 300_000,
    allowed_lateness_ms: int = 3 * HOUR_MS,
) -> tuple[dict[tuple[str, str], HourlyPostMetrics], set[str], int, int]:
    """Independent reference-free oracle simulating M1+M2+M3 business rules for black-box checks."""
    max_ts = 0
    watermark = 0
    seen_ids: set[str] = set()
    accepted: list[dict[str, Any]] = []
    malformed_count = 0
    late_dropped_count = 0

    for item in raw_stream:
        obj = item
        if isinstance(obj, str):
            try:
                obj = json.loads(obj)
            except Exception:
                malformed_count += 1
                continue
        if not isinstance(obj, dict):
            malformed_count += 1
            continue

        ver = obj.get("schema_version", "v1")
        if "schema_version" in obj and (not isinstance(ver, str) or ver not in ("v1", "v2")):
            malformed_count += 1
            continue

        ok_ids = all(
            isinstance(obj.get(k), str) and len(obj[k].strip()) > 0
            for k in ("event_id", "post_id", "author_id", "user_id")
        )
        if not ok_ids:
            malformed_count += 1
            continue

        ev_type = obj.get("event_type")
        if not isinstance(ev_type, str) or ev_type not in VALID_EVENT_TYPES:
            malformed_count += 1
            continue

        ev_ts = obj.get("event_ts_ms")
        if not isinstance(ev_ts, int) or isinstance(ev_ts, bool) or ev_ts <= 0:
            malformed_count += 1
            continue

        if "ingest_ts_ms" in obj:
            ing_ts = obj["ingest_ts_ms"]
            if not isinstance(ing_ts, int) or isinstance(ing_ts, bool) or ing_ts <= 0:
                malformed_count += 1
                continue
        else:
            ing_ts = ev_ts

        if ev_ts > ing_ts + MAX_FUTURE_SKEW_MS:
            malformed_count += 1
            continue

        if ver == "v2":
            plat = obj.get("client_platform")
            cat = obj.get("content_category")
            tsrc = obj.get("traffic_source", "unknown")
            dwell = obj.get("dwell_ms")
            sess = obj.get("session_id")
            cc = obj.get("country_code")
            if (
                plat not in VALID_PLATFORMS
                or cat not in VALID_CATEGORIES
                or tsrc not in VALID_TRAFFIC_SOURCES
                or not isinstance(dwell, int)
                or isinstance(dwell, bool)
                or dwell < 0
                or dwell > MAX_DWELL_MS
                or not isinstance(sess, str)
                or not sess.strip()
                or not isinstance(cc, str)
                or len(cc) != 2
                or not cc.isascii()
                or not cc.isalpha()
                or cc != cc.upper()
            ):
                malformed_count += 1
                continue
        else:
            cat = "unknown"
            dwell = 0

        eid = obj["event_id"].strip()
        if eid in seen_ids:
            continue

        part = epoch_ms_to_partition_hour(ev_ts)
        _, win_end = partition_hour_to_bounds_ms(part)
        if watermark >= win_end + allowed_lateness_ms:
            late_dropped_count += 1
            continue

        if ev_ts > max_ts:
            max_ts = ev_ts
            watermark = max(watermark, max_ts - watermark_delay_ms)

        seen_ids.add(eid)
        accepted.append(
            {
                "event_id": eid,
                "event_type": ev_type,
                "post_id": obj["post_id"].strip(),
                "author_id": obj["author_id"].strip(),
                "user_id": obj["user_id"].strip(),
                "event_ts_ms": ev_ts,
                "partition_hour": part,
                "content_category": cat,
                "dwell_ms": dwell,
            }
        )

    # Event-time ordered reaction state machine
    rx_by_pair: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for ev in accepted:
        if ev["event_type"] in ("like", "unlike"):
            rx_by_pair.setdefault((ev["user_id"], ev["post_id"]), []).append(ev)

    eff_delta: dict[str, int] = {}
    for items in rx_by_pair.values():
        items.sort(key=lambda e: (e["event_ts_ms"], e["event_id"]))
        liked = False
        for e in items:
            if e["event_type"] == "like":
                if not liked:
                    liked = True
                    eff_delta[e["event_id"]] = 1
                else:
                    eff_delta[e["event_id"]] = 0
            else:
                if liked:
                    liked = False
                    eff_delta[e["event_id"]] = -1
                else:
                    eff_delta[e["event_id"]] = 0

    metrics: dict[tuple[str, str], HourlyPostMetrics] = {}
    for ev in accepted:
        k = (ev["partition_hour"], ev["post_id"])
        m = metrics.get(k)
        if m is None:
            m = HourlyPostMetrics(
                partition_hour=ev["partition_hour"],
                post_id=ev["post_id"],
                author_id=ev["author_id"],
                content_category=ev["content_category"],
            )
            metrics[k] = m
        else:
            m.content_category = resolve_content_category(
                m.content_category, ev["content_category"]
            )
        m.accepted_event_count += 1
        m.total_dwell_ms += ev["dwell_ms"]
        et = ev["event_type"]
        if et == "impression":
            m.impression_count += 1
        elif et == "comment":
            m.comment_count += 1
        elif et == "share":
            m.share_count += 1
        elif et == "like" and eff_delta.get(ev["event_id"]) == 1:
            m.like_count += 1
        elif et == "unlike" and eff_delta.get(ev["event_id"]) == -1:
            m.unlike_count += 1

    for m in metrics.values():
        m.net_likes = m.like_count - m.unlike_count
        m.score_pts = compute_score_pts(
            m.impression_count, m.like_count, m.unlike_count, m.comment_count, m.share_count
        )
    return metrics, seen_ids, malformed_count, late_dropped_count


# ---------------------------------------------------------------------------
# Regression Test: MUST PASS on empty baseline environment/app AND reference
# ---------------------------------------------------------------------------
def test_v1_clean_event_ingestion_regression(tmp_path: Path) -> None:
    """Clean, in-order, deduplicated v1 social engagement ingestion must remain 100% intact."""
    clean_v1 = generate_clean_v1_stream(count=80, seed=DEFAULT_SEED)
    expected_metrics, expected_ids, bad_cnt, drop_cnt = _independent_oracle_aggregate(clean_v1)
    assert bad_cnt == 0
    assert drop_cnt == 0
    assert len(expected_ids) == 80

    # 1. parse_v1_event backward compatibility
    first = parse_v1_event(clean_v1[0])
    assert first.schema_version == "v1"
    assert first.event_id == clean_v1[0]["event_id"]

    # 2. SchemaRegistry + WatermarkWindowAggregator on clean v1 stream
    agg = WatermarkWindowAggregator()
    summary = agg.process_raw_batch(clean_v1)
    assert summary["accepted_events"] == 80
    assert summary["late_dropped"] == 0

    agg_map = {(m.partition_hour, m.post_id): m for m in agg.get_metrics()}
    assert set(agg_map.keys()) == set(expected_metrics.keys())
    for k, exp in expected_metrics.items():
        assert agg_map[k].business_tuple() == exp.business_tuple()

    # 3. IdempotentSink ingestion on clean v1 stream
    sink = IdempotentSink(tmp_path / "v1_clean.db")
    res = sink.ingest_raw_batch(clean_v1)
    assert res.accepted_new == 80
    assert res.dlq_late_dropped == 0

    sink_rows = sink.get_hourly_metrics()
    assert compute_metrics_checksum(sink_rows) == compute_metrics_checksum(expected_metrics.values())

    first_part = sorted({m.partition_hour for m in expected_metrics.values()})[0]
    expected_top5 = sort_trending_metrics(
        [m for m in expected_metrics.values() if m.partition_hour == first_part], top_k=5
    )
    assert sink.get_hourly_trending(first_part, top_k=5) == expected_top5


# ---------------------------------------------------------------------------
# M1: Multi-version Engagement Schema Registry (v1 & v2) + Traceable DLQ
# ---------------------------------------------------------------------------
def test_m1_schema_registry_v1_v2_and_dlq_isolation(tmp_path: Path) -> None:
    """M1 must support v1 & v2 (including unknown extra fields) and isolate 100% of dirty records to DLQ."""
    reg = SchemaRegistry()
    t0 = BASE_EPOCH_MS + 60_000
    valid_v1_explicit = {
        "event_id": "M1-V1-001",
        "schema_version": "v1",
        "event_type": "like",
        "post_id": "POST-0001",
        "author_id": "CR-001",
        "user_id": "USR-0001",
        "event_ts_ms": t0,
        "ingest_ts_ms": t0 + 1_500,
    }
    valid_v1_implicit = {
        "event_id": "M1-V1-002",
        "event_type": "impression",
        "post_id": "POST-0001",
        "author_id": "CR-001",
        "user_id": "USR-0002",
        "event_ts_ms": t0 + 5_000,
        "ingest_ts_ms": t0 + 6_000,
    }
    valid_v2 = {
        "event_id": "M1-V2-001",
        "schema_version": "v2",
        "event_type": "share",
        "post_id": "POST-0002",
        "author_id": "CR-002",
        "user_id": "USR-0003",
        "event_ts_ms": t0 + 10_000,
        "ingest_ts_ms": t0 + 12_000,
        "client_platform": "ios",
        "content_category": "short_video",
        "traffic_source": "for_you",
        "dwell_ms": 18_450,
        "session_id": "SES-881234",
        "country_code": "SG",
        "ab_bucket": "rank_v3",
        "network_type": "5g",
    }
    valid_v2_json_str = json.dumps(
        {
            "event_id": "M1-V2-002",
            "schema_version": "v2",
            "event_type": "comment",
            "post_id": "POST-0003",
            "author_id": "CR-003",
            "user_id": "USR-0004",
            "event_ts_ms": t0 + 20_000,
            "ingest_ts_ms": t0 + 22_000,
            "client_platform": "android",
            "content_category": "live_clip",
            "traffic_source": "search",
            "dwell_ms": 4_200,
            "session_id": "SES-991001",
            "country_code": "US",
        }
    )

    dirty_cases: list[tuple[Any, str]] = [
        ('{"event_id":"BAD-JSON",', "MALFORMED_JSON"),
        (["array", "not", "dict"], "MALFORMED_RECORD"),
        ({**valid_v1_explicit, "event_id": "BAD-VER", "schema_version": "v3"}, "UNSUPPORTED_SCHEMA_VERSION"),
        ({**valid_v1_explicit, "event_id": "BAD-MISS", "post_id": "   "}, "MISSING_REQUIRED_FIELD"),
        ({**valid_v1_explicit, "event_id": "BAD-TYPE", "event_type": "mega_boost"}, "INVALID_EVENT_TYPE"),
        ({**valid_v1_explicit, "event_id": "BAD-TS-NEG", "event_ts_ms": -100}, "INVALID_TIMESTAMP"),
        ({**valid_v1_explicit, "event_id": "BAD-TS-BOOL", "event_ts_ms": True}, "INVALID_TIMESTAMP"),
        (
            {
                **valid_v1_explicit,
                "event_id": "BAD-SKEW",
                "event_ts_ms": t0 + MAX_FUTURE_SKEW_MS + 120_000,
                "ingest_ts_ms": t0,
            },
            "FUTURE_CLOCK_SKEW",
        ),
        ({**valid_v2, "event_id": "BAD-V2-DWELL", "dwell_ms": -1}, "INVALID_V2_FIELD"),
        ({**valid_v2, "event_id": "BAD-V2-PLAT", "client_platform": "windows_phone"}, "INVALID_V2_FIELD"),
        ({**valid_v2, "event_id": "BAD-V2-CC", "country_code": "USA"}, "INVALID_V2_FIELD"),
        ({**valid_v2, "event_id": "BAD-V2-SES", "session_id": ""}, "INVALID_V2_FIELD"),
    ]

    mixed_batch: list[Any] = [
        valid_v1_explicit,
        valid_v1_implicit,
        valid_v2,
        valid_v2_json_str,
        *[payload for payload, _ in dirty_cases],
    ]

    accepted, dlq = reg.ingest_batch(mixed_batch)
    assert len(accepted) == 4
    assert len(dlq) == len(dirty_cases)

    # Check canonicalization and v2 extension preservation
    by_id = {ev.event_id: ev for ev in accepted}
    assert by_id["M1-V1-002"].schema_version == "v1"
    assert by_id["M1-V1-002"].content_category == "unknown"
    assert by_id["M1-V2-001"].schema_version == "v2"
    assert by_id["M1-V2-001"].dwell_ms == 18_450
    assert by_id["M1-V2-001"].raw_extras == {"ab_bucket": "rank_v3", "network_type": "5g"}
    assert len(by_id["M1-V2-001"].payload_hash) == 64
    assert by_id["M1-V2-002"].client_platform == "android"

    # Check every expected DLQ error_code was accurately classified
    observed_codes = [rec.error_code for rec in dlq]
    expected_codes = [code for _, code in dirty_cases]
    assert observed_codes == expected_codes
    assert all(rec.dlq_id.startswith("DLQ-") and rec.source_stage == "schema_registry" for rec in dlq)

    # Check filtering, stats, and JSONL export
    assert len(reg.get_dlq_records("INVALID_V2_FIELD")) == 4
    assert len(reg.get_dlq_records("FUTURE_CLOCK_SKEW")) == 1
    stats = reg.get_stats()
    assert stats["v1_accepted"] == 2
    assert stats["v2_accepted"] == 2
    assert stats["dlq_total"] == len(dirty_cases)

    dlq_file = tmp_path / "dlq_export.jsonl"
    exported = reg.export_dlq_jsonl(dlq_file)
    assert exported == len(dirty_cases)
    lines = dlq_file.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == len(dirty_cases)
    assert json.loads(lines[0])["error_code"] == "MALFORMED_JSON"


# ---------------------------------------------------------------------------
# M2: Event-Time Watermark Tracker, Allowed-Lateness Folding & Corrections
# ---------------------------------------------------------------------------
def test_m2_watermark_allowed_lateness_and_trending_corrections() -> None:
    """M2 must fold multi-hour late events within allowed_lateness, emit exact deltas, and quarantine expired stragglers."""
    reg = SchemaRegistry()
    agg = WatermarkWindowAggregator(
        watermark_delay_ms=300_000,  # 5 min
        allowed_lateness_ms=3 * HOUR_MS,  # 3 hours
    )

    h0 = BASE_EPOCH_MS  # 2026-04-12T00:00Z, window_end = h0 + 1h
    p_h0 = epoch_ms_to_partition_hour(h0)

    # Step 1: On-time events in Hour 0 -> POST-A leads early (100 pts) over POST-B (20 pts)
    batch1 = [
        {
            "event_id": "M2-ON-1",
            "schema_version": "v2",
            "event_type": "share",
            "post_id": "POST-A",
            "author_id": "CR-001",
            "user_id": "USR-001",
            "event_ts_ms": h0 + 600_000,
            "ingest_ts_ms": h0 + 601_000,
            "client_platform": "ios",
            "content_category": "short_video",
            "traffic_source": "for_you",
            "dwell_ms": 5_000,
            "session_id": "S1",
            "country_code": "US",
        },
        {
            "event_id": "M2-ON-2",
            "schema_version": "v2",
            "event_type": "share",
            "post_id": "POST-A",
            "author_id": "CR-001",
            "user_id": "USR-002",
            "event_ts_ms": h0 + 900_000,
            "ingest_ts_ms": h0 + 901_000,
            "client_platform": "ios",
            "content_category": "short_video",
            "traffic_source": "for_you",
            "dwell_ms": 4_000,
            "session_id": "S2",
            "country_code": "US",
        },
        {
            "event_id": "M2-ON-3",
            "schema_version": "v1",
            "event_type": "like",
            "post_id": "POST-B",
            "author_id": "CR-002",
            "user_id": "USR-003",
            "event_ts_ms": h0 + 1_200_000,
            "ingest_ts_ms": h0 + 1_201_000,
        },
    ]
    agg.process_raw_batch(batch1, registry=reg)
    assert agg.get_hourly_trending(p_h0, top_k=2)[0].post_id == "POST-A"

    # Step 2: Advance watermark to Hour 2:30 (1h25m past h0 window_end -> inside 3h allowed lateness!)
    wm_advance_ev = {
        "event_id": "M2-ADV-H2",
        "schema_version": "v1",
        "event_type": "impression",
        "post_id": "POST-C",
        "author_id": "CR-003",
        "user_id": "USR-010",
        "event_ts_ms": h0 + 2 * HOUR_MS + 1_800_000,  # 02:30Z -> wm = 02:25Z
        "ingest_ts_ms": h0 + 2 * HOUR_MS + 1_805_000,
    }
    agg.process_raw_batch([wm_advance_ev], registry=reg)
    wm_mid = agg.watermark_ts_ms
    assert wm_mid == h0 + 2 * HOUR_MS + 1_500_000

    # Step 3: Late mobile burst for POST-B in Hour 0 (3 shares = +120 pts -> total 130 pts > POST-A's 80 pts!)
    late_burst = [
        {
            "event_id": f"M2-LATE-{i}",
            "schema_version": "v2",
            "event_type": "share",
            "post_id": "POST-B",
            "author_id": "CR-002",
            "user_id": f"USR-10{i}",
            "event_ts_ms": h0 + 1_500_000 + i * 1_000,
            "ingest_ts_ms": h0 + 2 * HOUR_MS + 1_810_000 + i * 1_000,
            "client_platform": "android",
            "content_category": "photo_post",
            "traffic_source": "share_link",
            "dwell_ms": 3_000,
            "session_id": f"SL-{i}",
            "country_code": "CN",
        }
        for i in range(1, 4)
    ]
    res_late = agg.process_raw_batch(late_burst, registry=reg)
    assert res_late["late_folded"] == 3
    assert res_late["late_dropped"] == 0
    assert res_late["correction_deltas"] == 3
    assert agg.watermark_ts_ms == wm_mid  # Watermark MUST remain monotonic (never regress)

    # POST-B must now overtake POST-A as #1 trending in Hour 0!
    trending_after = agg.get_hourly_trending(p_h0, top_k=2)
    assert trending_after[0].post_id == "POST-B"
    assert trending_after[0].score_pts == 130
    assert trending_after[1].post_id == "POST-A"
    assert trending_after[1].score_pts == 80

    deltas = agg.get_correction_deltas(p_h0)
    assert len(deltas) == 3
    assert sum(d.score_pts_delta for d in deltas) == 120
    assert all(d.reason == "LATE_EVENT_FOLDED" and d.lateness_ms == wm_mid - (h0 + HOUR_MS) for d in deltas)
    assert [d.new_revision for d in deltas] == [2, 3, 4]

    # Step 4: Exact boundary test — advance watermark to EXACTLY h0_end + 3h (= h0 + 4h)
    boundary_advance = {
        "event_id": "M2-ADV-EXPIRE",
        "schema_version": "v1",
        "event_type": "impression",
        "post_id": "POST-C",
        "author_id": "CR-003",
        "user_id": "USR-020",
        "event_ts_ms": h0 + 4 * HOUR_MS + 300_000,  # wm = h0 + 4h = h0_end + 3h
        "ingest_ts_ms": h0 + 4 * HOUR_MS + 301_000,
    }
    agg.process_raw_batch([boundary_advance], registry=reg)
    assert agg.watermark_ts_ms == h0 + 4 * HOUR_MS

    expired_ev = {
        "event_id": "M2-EXPIRED-1",
        "schema_version": "v1",
        "event_type": "share",
        "post_id": "POST-A",
        "author_id": "CR-001",
        "user_id": "USR-999",
        "event_ts_ms": h0 + 2_000_000,
        "ingest_ts_ms": h0 + 4 * HOUR_MS + 310_000,
    }
    res_exp = agg.process_raw_batch([expired_ev], registry=reg)
    assert res_exp["late_dropped"] == 1
    assert res_exp["late_folded"] == 0
    # POST-A score must stay 80 (expired event NOT folded)
    assert agg.get_hourly_trending(p_h0, top_k=2)[1].score_pts == 80
    late_dlq = agg.get_late_dlq_records()
    assert len(late_dlq) == 1
    assert late_dlq[0].error_code == "LATE_BEYOND_WATERMARK"
    assert late_dlq[0].observed_event_id == "M2-EXPIRED-1"


# ---------------------------------------------------------------------------
# M3: Transactional SQLite WAL Sink, UNIQUE(event_id), Reaction State & Replay
# ---------------------------------------------------------------------------
def test_m3_idempotent_sqlite_wal_sink_reaction_state_and_dlq_replay(tmp_path: Path) -> None:
    """M3 must guarantee SQLite WAL, UNIQUE(event_id) zero-rowid-shift dedup, reaction state machine & DLQ replay."""
    db_path = tmp_path / "m3_sink.db"
    sink = IdempotentSink(db_path)
    assert sink.get_journal_mode() == "wal"

    # Verify DB-level primary key / UNIQUE constraint on accepted_events(event_id)
    with sqlite3.connect(str(db_path)) as conn:
        cols = conn.execute("PRAGMA table_info(accepted_events)").fetchall()
        pk_cols = [c[1] for c in cols if c[5] > 0]
        assert pk_cols == ["event_id"], f"accepted_events must enforce PRIMARY KEY(event_id), got {pk_cols}"

    h0 = BASE_EPOCH_MS
    h1 = BASE_EPOCH_MS + HOUR_MS
    p0 = epoch_ms_to_partition_hour(h0)
    p1 = epoch_ms_to_partition_hour(h1)

    def mk_ev(eid: str, etype: str, post: str, user: str, ts: int, ing: int) -> dict[str, Any]:
        return {
            "event_id": eid,
            "schema_version": "v2",
            "event_type": etype,
            "post_id": post,
            "author_id": "CR-001",
            "user_id": user,
            "event_ts_ms": ts,
            "ingest_ts_ms": ing,
            "client_platform": "ios",
            "content_category": "short_video",
            "traffic_source": "for_you",
            "dwell_ms": 1_000,
            "session_id": f"S-{eid}",
            "country_code": "CN",
        }

    # Complex reaction + dedup + dirty batch:
    # 1. U1 on P1: out-of-order UNLIKE arrives FIRST (T+60s), LIKE arrives SECOND (T) -> net 0, like=1, unlike=1
    # 2. U2 on P1: redundant double LIKE with DIFFERENT event_ids -> net +1, like=1
    # 3. U3 on P1: orphan UNLIKE (never liked) -> net 0, unlike=0
    # 4. U4 on P1: toggle LIKE -> UNLIKE -> LIKE -> net +1, like=2, unlike=1
    # 5. U5 on P2: cross-hour LIKE in H0, UNLIKE in H1 -> H0 net +1, H1 net -1
    # 6. Dirty record that will be fixed & replayed from DLQ
    dirty_fixable = {
        "event_id": "M3-FIX-1",
        "schema_version": "v2",
        "event_type": "share",
        "post_id": "POST-P2",
        "author_id": "CR-001",
        "user_id": "USR-9",
        "event_ts_ms": h0 + 50_000,
        "ingest_ts_ms": h0 + 55_000,
        "client_platform": "ios",
        "content_category": "short_video",
        "traffic_source": "for_you",
        "dwell_ms": -500,  # INVALID -> DLQ
        "session_id": "S-FIX",
        "country_code": "US",
    }

    batch_a = [
        mk_ev("R-U1-UNLIKE", "unlike", "POST-P1", "U1", h0 + 160_000, h0 + 161_000),  # arrives before like!
        mk_ev("R-U2-L1", "like", "POST-P1", "U2", h0 + 100_000, h0 + 101_000),
        mk_ev("R-U2-L2", "like", "POST-P1", "U2", h0 + 120_000, h0 + 121_000),  # redundant like
        mk_ev("R-U3-ORPHAN", "unlike", "POST-P1", "U3", h0 + 130_000, h0 + 131_000),  # orphan unlike
        mk_ev("R-U4-L1", "like", "POST-P1", "U4", h0 + 200_000, h0 + 201_000),
        mk_ev("R-U4-U1", "unlike", "POST-P1", "U4", h0 + 220_000, h0 + 221_000),
        mk_ev("R-U4-L2", "like", "POST-P1", "U4", h0 + 240_000, h0 + 241_000),
        mk_ev("R-U5-H0-L", "like", "POST-P2", "U5", h0 + 3_500_000, h0 + 3_501_000),
        mk_ev("R-U2-L1", "like", "POST-P1", "U2", h0 + 100_000, h0 + 150_000),  # in-batch exact duplicate!
        dirty_fixable,
    ]
    res_a = sink.ingest_raw_batch(batch_a)
    assert res_a.accepted_new == 8
    assert res_a.duplicates_skipped == 1
    assert res_a.dlq_malformed == 1

    # Before U1's delayed LIKE arrives, U1's orphan UNLIKE must have been suppressed (0 unlikes for U1)
    assert sink.get_reaction_state("U1", "POST-P1") is False
    assert sink.get_reaction_state("U2", "POST-P1") is True
    assert sink.get_reaction_state("U3", "POST-P1") is False
    assert sink.get_reaction_state("U4", "POST-P1") is True

    # Batch B: U1's delayed LIKE (event_ts=h0+100s < h0+160s!) arrives + U5's H1 UNLIKE arrives
    batch_b = [
        mk_ev("R-U1-LIKE", "like", "POST-P1", "U1", h0 + 100_000, h0 + 500_000),
        mk_ev("R-U5-H1-U", "unlike", "POST-P2", "U5", h1 + 120_000, h1 + 125_000),
    ]
    res_b = sink.ingest_raw_batch(batch_b)
    assert res_b.accepted_new == 2
    assert res_b.correction_deltas_emitted >= 1  # REACTION_STATE_RECALC for R-U1-UNLIKE!

    # Verify exact metrics for POST-P1 in H0:
    # U1: +1 like, +1 unlike (net 0)
    # U2: +1 like (redundant suppressed, net +1)
    # U3: 0 (orphan unlike suppressed)
    # U4: +2 likes, +1 unlike (net +1)
    # Total POST-P1: like_count=4, unlike_count=2, net_likes=2, score_pts=20
    metrics_p0 = {m.post_id: m for m in sink.get_hourly_metrics(p0)}
    p1_m = metrics_p0["POST-P1"]
    assert p1_m.like_count == 4
    assert p1_m.unlike_count == 2
    assert p1_m.net_likes == 2
    assert p1_m.score_pts == 20
    assert sink.get_reaction_state("U1", "POST-P1") is False
    assert sink.get_reaction_state("U5", "POST-P2") is False

    # Verify cross-hour POST-P2: H0 has +1 like (+10 pts), H1 has +1 unlike (-10 pts)
    assert metrics_p0["POST-P2"].net_likes == 1
    assert metrics_p0["POST-P2"].score_pts == 10
    metrics_p1 = {m.post_id: m for m in sink.get_hourly_metrics(p1)}
    assert metrics_p1["POST-P2"].unlike_count == 1
    assert metrics_p1["POST-P2"].net_likes == -1
    assert metrics_p1["POST-P2"].score_pts == -10

    # Snapshot exact SQLite rowids and metrics checksum before cold restart + full replay
    with sqlite3.connect(str(db_path)) as conn:
        rowids_before = dict(conn.execute("SELECT event_id, rowid FROM accepted_events").fetchall())
    checksum_before = compute_metrics_checksum(sink.get_hourly_metrics())
    wm_before = sink.aggregator.watermark_ts_ms

    # Cold restart fresh IdempotentSink instance and replay BOTH batches verbatim
    sink_restarted = IdempotentSink(db_path)
    assert sink_restarted.aggregator.watermark_ts_ms == wm_before
    replay_dup = sink_restarted.ingest_raw_batch(batch_a + batch_b)
    assert replay_dup.accepted_new == 0
    assert replay_dup.duplicates_skipped == 11  # 9 valid in batch_a + 2 in batch_b

    with sqlite3.connect(str(db_path)) as conn:
        rowids_after = dict(conn.execute("SELECT event_id, rowid FROM accepted_events").fetchall())
    assert rowids_after == rowids_before, "Duplicate replay must NOT overwrite or shift SQLite rowids!"
    assert compute_metrics_checksum(sink_restarted.get_hourly_metrics()) == checksum_before

    # DLQ replay idempotency: patch dirty_fixable and replay TWICE
    dlq_rows = sink_restarted.get_dlq_records("INVALID_V2_FIELD")
    assert len(dlq_rows) == 1
    assert dlq_rows[0]["replayed"] == 0
    patched = {**dirty_fixable, "dwell_ms": 2_500}

    rp1 = sink_restarted.replay_dlq_batch([patched], source_dlq_ids=[dlq_rows[0]["dlq_id"]])
    assert rp1.accepted_new == 1
    assert sink_restarted.get_dlq_records("INVALID_V2_FIELD")[0]["replayed"] == 1
    p2_after_rp1 = {m.post_id: m for m in sink_restarted.get_hourly_metrics(p0)}["POST-P2"]
    assert p2_after_rp1.share_count == 1
    assert p2_after_rp1.score_pts == 50  # 10 (like) + 40 (share)

    with sqlite3.connect(str(db_path)) as conn:
        rowids_post_rp1 = dict(conn.execute("SELECT event_id, rowid FROM accepted_events").fetchall())

    # Second replay of identical patched event -> ZERO new rows, ZERO rowid shift, ZERO metric change
    rp2 = sink_restarted.replay_dlq_batch([patched], source_dlq_ids=[dlq_rows[0]["dlq_id"]])
    assert rp2.accepted_new == 0
    assert rp2.duplicates_skipped == 1
    with sqlite3.connect(str(db_path)) as conn:
        rowids_post_rp2 = dict(conn.execute("SELECT event_id, rowid FROM accepted_events").fetchall())
    assert rowids_post_rp2 == rowids_post_rp1
    assert {m.post_id: m for m in sink_restarted.get_hourly_metrics(p0)}["POST-P2"].score_pts == 50

    # Post-watermark duplicate retry: advance watermark 5 hours forward, then replay an already-accepted H0 event.
    # Dedup MUST run BEFORE watermark drop so retries of accepted events never pollute LATE_BEYOND_WATERMARK DLQ!
    wm_jump = mk_ev("R-WM-H5", "impression", "POST-P2", "U9", h0 + 5 * HOUR_MS + 600_000, h0 + 5 * HOUR_MS + 601_000)
    sink_restarted.ingest_raw_batch([wm_jump])
    late_retry = sink_restarted.ingest_raw_batch([batch_a[1]])  # R-U2-L1 from H0, already accepted!
    assert late_retry.accepted_new == 0
    assert late_retry.duplicates_skipped == 1
    assert late_retry.dlq_late_dropped == 0
    assert sink_restarted.get_dlq_records("LATE_BEYOND_WATERMARK") == []


# ---------------------------------------------------------------------------
# M4: Atomic Partition Backfill, Rollback Safety, Lineage & Reconciliation
# ---------------------------------------------------------------------------
def test_m4_atomic_partition_backfill_lineage_and_zero_discrepancy_reconciliation(
    tmp_path: Path,
) -> None:
    """M4 must guarantee atomic rollback on fault, partition isolation, ultra-late recovery & 0-discrepancy reconciliation."""
    db_path = tmp_path / "m4_backfill.db"
    workload = generate_social_workload(
        hours=6,
        events_per_hour=140,
        seed=DEFAULT_SEED ^ 0x4444,
        ultra_late_ratio=0.08,
    )
    partitions = workload["partitions"]
    auth_by_part = workload["authoritative_by_partition"]

    # Add an explicit cross-partition ultra-late recovery test case:
    # Hour 0 ultra-late LIKE (dropped during streaming) + Hour 1 on-time UNLIKE by same (user, post)
    h0 = BASE_EPOCH_MS
    h1 = BASE_EPOCH_MS + HOUR_MS
    p0, p1 = partitions[0], partitions[1]
    x_like = {
        "event_id": "M4-XREC-H0-LIKE",
        "schema_version": "v2",
        "event_type": "like",
        "post_id": "POST-0001",
        "author_id": "CR-001",
        "user_id": "USR-XBACKFILL",
        "event_ts_ms": h0 + 1_000_000,
        "ingest_ts_ms": h0 + 5 * HOUR_MS + 600_000,  # Arrives 5h+ late -> dropped by streaming
        "client_platform": "ios",
        "content_category": "short_video",
        "traffic_source": "for_you",
        "dwell_ms": 1_500,
        "session_id": "SX-1",
        "country_code": "US",
    }
    x_unlike = {
        "event_id": "M4-XREC-H1-UNLIKE",
        "schema_version": "v2",
        "event_type": "unlike",
        "post_id": "POST-0001",
        "author_id": "CR-001",
        "user_id": "USR-XBACKFILL",
        "event_ts_ms": h1 + 500_000,
        "ingest_ts_ms": h1 + 505_000,  # Arrives on-time in H1 -> initially orphan (0)
        "client_platform": "ios",
        "content_category": "short_video",
        "traffic_source": "for_you",
        "dwell_ms": 900,
        "session_id": "SX-2",
        "country_code": "US",
    }
    stream = list(workload["stream_events"]) + [x_unlike, x_like]
    stream.sort(key=lambda r: r["ingest_ts_ms"] if isinstance(r, dict) and isinstance(r.get("ingest_ts_ms"), int) else 0)
    auth_p0 = list(auth_by_part[p0]) + [x_like]

    sink = IdempotentSink(db_path)
    sink.ingest_raw_batch(stream)

    # Confirm x_like was quarantined as LATE_BEYOND_WATERMARK during streaming
    late_dlq_ids = {r["observed_event_id"] for r in sink.get_dlq_records("LATE_BEYOND_WATERMARK")}
    assert "M4-XREC-H0-LIKE" in late_dlq_ids

    runner = BackfillRunner(db_path)

    # 1. Pre-backfill streaming reconciliation must already show 0 discrepancy
    pre_rec = runner.reconcile_partitions()
    assert pre_rec.is_consistent is True
    assert pre_rec.discrepancy_count == 0
    assert pre_rec.streaming_checksum == pre_rec.offline_checksum

    # 2. Fault-injection atomicity check: abort before commit must leave DB bit-for-bit unchanged
    ck_p0_before = runner.compute_partition_checksum([p0])
    ck_untouched_before = runner.compute_partition_checksum(partitions[2:])
    count_before = sink.get_accepted_event_count()

    with pytest.raises(RuntimeError, match="Injected fault"):
        runner.backfill_partitions(
            target_partitions=[p0],
            raw_source_events=auth_p0,
            run_id="BF-FAULT-TEST",
            inject_fault_stage="before_commit",
        )

    assert runner.compute_partition_checksum([p0]) == ck_p0_before
    assert sink.get_accepted_event_count() == count_before
    assert runner.list_backfill_runs() == []

    # 3. Clean atomic backfill of partition p0 (recovers ultra-late events + cascades x_unlike activation in p1!)
    p1_post1_before = {m.post_id: m for m in sink.get_hourly_metrics(p1)}["POST-0001"]
    bf_report = runner.backfill_partitions(
        target_partitions=[p0],
        raw_source_events=auth_p0 + [copy.deepcopy(x_like)],  # includes duplicate to verify dedup
        run_id="BF-CLEAN-P0",
    )
    assert bf_report.status == "COMMITTED"
    assert bf_report.late_recovered_count > 0
    assert bf_report.discrepancy_count == 0
    assert bf_report.before_checksum == ck_p0_before
    assert bf_report.after_checksum != ck_p0_before

    # Verify cross-partition cascade activated M4-XREC-H1-UNLIKE in p1 (+1 unlike, -10 score_pts)
    p1_post1_after = {m.post_id: m for m in sink.get_hourly_metrics(p1)}["POST-0001"]
    assert p1_post1_after.unlike_count == p1_post1_before.unlike_count + 1
    assert p1_post1_after.score_pts == p1_post1_before.score_pts - 10

    # Untouched partitions (p2..p5) must remain completely isolated and unchanged
    assert runner.compute_partition_checksum(partitions[2:]) == ck_untouched_before

    # Full reconciliation across ALL partitions (including cascade-updated p1!) must prove 0 discrepancy
    post_rec = runner.reconcile_partitions()
    assert post_rec.is_consistent is True
    assert post_rec.discrepancy_count == 0
    assert post_rec.streaming_checksum == post_rec.offline_checksum

    # Lineage table recorded run accurately
    runs = runner.list_backfill_runs()
    assert len(runs) == 1
    assert runs[0]["run_id"] == "BF-CLEAN-P0"
    assert runs[0]["late_recovered_count"] == bf_report.late_recovered_count

    # 4. Idempotent repeat backfill (both same run_id and fresh run_id)
    bf_same = runner.backfill_partitions([p0], auth_p0, run_id="BF-CLEAN-P0")
    assert bf_same.after_checksum == bf_report.after_checksum
    bf_repeat = runner.backfill_partitions([p0], auth_p0, run_id="BF-CLEAN-P0-REPEAT")
    assert bf_repeat.late_recovered_count == 0
    assert bf_repeat.before_checksum == bf_report.after_checksum
    assert bf_repeat.after_checksum == bf_report.after_checksum
    assert bf_repeat.discrepancy_count == 0

    # 5. Corruption detection & self-healing via reconcile + backfill
    with sqlite3.connect(str(db_path)) as conn:
        conn.execute(
            "UPDATE hourly_post_metrics SET score_pts = score_pts + 99999 WHERE partition_hour = ? AND post_id = 'POST-0001'",
            (p0,),
        )
        conn.commit()
    broken_rec = runner.reconcile_partitions([p0])
    assert broken_rec.is_consistent is False
    assert broken_rec.discrepancy_count >= 1

    healed = runner.backfill_partitions([p0], auth_p0, run_id="BF-HEAL-P0")
    assert healed.discrepancy_count == 0
    assert healed.after_checksum == bf_report.after_checksum
    assert runner.reconcile_partitions().is_consistent is True

    # 6. CLI reconcile subcommand verification
    proc = subprocess.run(
        [sys.executable, "-m", "app.cli", "reconcile", "--db", str(db_path)],
        capture_output=True,
        text=True,
        check=True,
        timeout=60,
    )
    cli_rec = json.loads(proc.stdout)
    assert cli_rec["is_consistent"] is True
    assert cli_rec["discrepancy_count"] == 0


# ---------------------------------------------------------------------------
# E2E: 12-Hour Pipeline SLA + SystemRandom Order-Invariance Anti-Cheat Audit
# ---------------------------------------------------------------------------
def test_e2e_12h_pipeline_sla_and_systemrandom_out_of_order_anticheat(tmp_path: Path) -> None:
    """Verify 12h pipeline SLA via CLI and defeat hardcoding via SystemRandom out-of-order/replay streams."""
    # Part A: Deterministic 12-hour benchmark SLA via CLI
    bm_db = tmp_path / "e2e_12h.db"
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "app.cli",
            "benchmark",
            "--db",
            str(bm_db),
            "--hours",
            "12",
            "--events-per-hour",
            "260",
            "--seed",
            str(DEFAULT_SEED),
        ],
        capture_output=True,
        text=True,
        check=True,
        timeout=120,
    )
    bm = json.loads(proc.stdout)
    assert bm["pipeline_mode"] == "pulsestream_v2_refactored"
    assert bm["journal_mode"] == "wal"
    assert bm["elapsed_ms"] < 5000.0
    assert bm["events_per_sec"] >= 500.0
    assert bm["rss_end_mb"] < 128.0
    assert bm["stream_dlq_malformed"] > 0
    assert bm["stream_dlq_late_dropped"] > 0
    assert bm["stream_late_folded"] > 0
    assert bm["correction_deltas_emitted"] > 0
    assert bm["replay_accepted_new"] == 0
    assert bm["backfill_status"] == "COMMITTED"
    assert bm["backfill_late_recovered"] > 0
    assert bm["pre_backfill_discrepancies"] == 0
    assert bm["post_backfill_discrepancies"] == 0
    assert bm["post_backfill_consistent"] is True

    # Part B: Unseeded SystemRandom dynamic stream vs independent oracle
    sys_rng = random.SystemRandom()
    dyn = generate_dynamic_random_stream(sys_rng, hours=5, events_per_hour=100)
    dyn_stream = dyn["stream_events"]

    expected_metrics, expected_ids, expected_bad, expected_drop = _independent_oracle_aggregate(
        dyn_stream
    )

    dyn_db = tmp_path / "sysrand_stream.db"
    sink = IdempotentSink(dyn_db)

    # Stream in randomized micro-batch chunk sizes
    idx = 0
    tot_bad = 0
    tot_drop = 0
    while idx < len(dyn_stream):
        step = sys_rng.randint(15, 75)
        r = sink.ingest_raw_batch(dyn_stream[idx : idx + step])
        tot_bad += r.dlq_malformed
        tot_drop += r.dlq_late_dropped
        idx += step

    assert tot_bad == expected_bad
    assert tot_drop == expected_drop
    assert sink.get_accepted_event_count() == len(expected_ids)
    assert compute_metrics_checksum(sink.get_hourly_metrics()) == compute_metrics_checksum(
        expected_metrics.values()
    )

    # Full reconciliation on dynamic SystemRandom DB
    rec = BackfillRunner(dyn_db).reconcile_partitions()
    assert rec.is_consistent is True
    assert rec.discrepancy_count == 0
    assert rec.streaming_checksum == compute_metrics_checksum(expected_metrics.values())

    # Order-invariance proof under TWO completely independent SystemRandom permutations
    # (using large allowed_lateness so both permutations accept the identical valid set)
    flat_valid: list[dict[str, Any]] = []
    for part_evs in dyn["authoritative_by_partition"].values():
        flat_valid.extend(part_evs)
    # Add random duplicates into both shuffled copies
    extra_dups = [copy.deepcopy(flat_valid[sys_rng.randrange(len(flat_valid))]) for _ in range(40)]
    perm_a = copy.deepcopy(flat_valid + extra_dups)
    perm_b = copy.deepcopy(flat_valid + extra_dups)
    sys_rng.shuffle(perm_a)
    sys_rng.shuffle(perm_b)

    sink_a = IdempotentSink(tmp_path / "perm_a.db", allowed_lateness_ms=48 * HOUR_MS)
    sink_b = IdempotentSink(tmp_path / "perm_b.db", allowed_lateness_ms=48 * HOUR_MS)
    sink_a.ingest_raw_batch(perm_a)
    sink_b.ingest_raw_batch(perm_b)

    ck_a = compute_metrics_checksum(sink_a.get_hourly_metrics())
    ck_b = compute_metrics_checksum(sink_b.get_hourly_metrics())
    assert ck_a == ck_b, "Order-invariance broken: different arrival permutations produced different metrics!"
    for part in dyn["partitions"]:
        assert sink_a.get_hourly_trending(part, top_k=10) == sink_b.get_hourly_trending(part, top_k=10)
