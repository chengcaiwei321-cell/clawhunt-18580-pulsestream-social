"""Deterministic & randomized synthetic social-content engagement stream generator (#18580 / #09567)."""

from __future__ import annotations

import copy
import random
from typing import Any

from .models import (
    BASE_EPOCH_MS,
    DEFAULT_SEED,
    HOUR_MS,
    MAX_FUTURE_SKEW_MS,
    epoch_ms_to_partition_hour,
)

CATEGORIES_LIST = ("short_video", "photo_post", "live_clip", "article", "audio_note")
PLATFORMS_LIST = ("ios", "android", "web", "miniapp")
TRAFFIC_SOURCES_LIST = ("for_you", "following", "search", "share_link", "notification")
COUNTRIES_LIST = ("CN", "US", "JP", "SG", "GB", "DE", "KR", "BR")
NETWORK_TYPES = ("5g", "4g", "wifi", "3g_weak", "offline_cache_flush")


def build_social_catalog(seed: int = DEFAULT_SEED) -> dict[str, Any]:
    """Build deterministic creators, posts, and mobile user population."""
    rng = random.Random(seed ^ 0x5A17)
    creators = [f"CR-{i:03d}" for i in range(1, 41)]
    posts: list[dict[str, Any]] = []
    for idx in range(1, 121):
        author_id = creators[(idx - 1) % len(creators)]
        category = CATEGORIES_LIST[rng.randrange(len(CATEGORIES_LIST))]
        # Zipf-like popularity weights with top viral contenders
        if idx <= 12:
            weight = 14.0 - (idx * 0.6)
        elif idx <= 40:
            weight = 4.5
        else:
            weight = 1.2
        posts.append(
            {
                "post_id": f"POST-{idx:04d}",
                "author_id": author_id,
                "content_category": category,
                "weight": weight,
            }
        )
    users = [f"USR-{i:04d}" for i in range(1, 601)]
    return {"creators": creators, "posts": posts, "users": users}


def _make_v1_event(
    *,
    event_id: str,
    event_type: str,
    post: dict[str, Any],
    user_id: str,
    event_ts_ms: int,
    ingest_ts_ms: int,
    omit_version: bool = False,
) -> dict[str, Any]:
    rec: dict[str, Any] = {
        "event_id": event_id,
        "event_type": event_type,
        "post_id": post["post_id"],
        "author_id": post["author_id"],
        "user_id": user_id,
        "event_ts_ms": event_ts_ms,
        "ingest_ts_ms": ingest_ts_ms,
    }
    if not omit_version:
        rec["schema_version"] = "v1"
    return rec


def _make_v2_event(
    *,
    event_id: str,
    event_type: str,
    post: dict[str, Any],
    user_id: str,
    event_ts_ms: int,
    ingest_ts_ms: int,
    rng: random.Random,
    include_extension_fields: bool = True,
) -> dict[str, Any]:
    dwell_ms = (
        rng.randint(800, 48_000)
        if event_type in ("impression", "comment", "share")
        else rng.randint(250, 12_000)
    )
    rec: dict[str, Any] = {
        "event_id": event_id,
        "schema_version": "v2",
        "event_type": event_type,
        "post_id": post["post_id"],
        "author_id": post["author_id"],
        "user_id": user_id,
        "event_ts_ms": event_ts_ms,
        "ingest_ts_ms": ingest_ts_ms,
        "client_platform": PLATFORMS_LIST[rng.randrange(len(PLATFORMS_LIST))],
        "content_category": post["content_category"],
        "traffic_source": TRAFFIC_SOURCES_LIST[rng.randrange(len(TRAFFIC_SOURCES_LIST))],
        "dwell_ms": dwell_ms,
        "session_id": f"SES-{rng.randint(100000, 999999)}",
        "country_code": COUNTRIES_LIST[rng.randrange(len(COUNTRIES_LIST))],
    }
    if include_extension_fields:
        rec["ab_bucket"] = f"rank_v{rng.randint(1, 4)}"
        rec["network_type"] = NETWORK_TYPES[rng.randrange(len(NETWORK_TYPES))]
        rec["app_build"] = f"7.{rng.randint(10, 29)}.{rng.randint(0, 9)}"
    return rec


def generate_clean_v1_stream(
    count: int = 80,
    seed: int = DEFAULT_SEED,
    base_epoch_ms: int = BASE_EPOCH_MS,
) -> list[dict[str, Any]]:
    """Generate clean, strictly in-order, deduplicated v1 social events for baseline regression tests."""
    rng = random.Random(seed ^ 0x1111)
    catalog = build_social_catalog(seed)
    posts = catalog["posts"][:15]
    users = catalog["users"][:40]

    events: list[dict[str, Any]] = []
    event_types_pool = ("impression", "impression", "like", "comment", "share")
    liked_pairs: set[tuple[str, str]] = set()
    cur_ts = base_epoch_ms + 10_000

    for idx in range(1, count + 1):
        cur_ts += rng.randint(5_000, 25_000)
        post = posts[rng.randrange(len(posts))]
        user = users[rng.randrange(len(users))]
        ev_type = event_types_pool[rng.randrange(len(event_types_pool))]

        # Keep clean v1 stream free of duplicate likes or orphan unlikes
        if ev_type == "like" and (user, post["post_id"]) in liked_pairs:
            ev_type = "unlike"
            liked_pairs.remove((user, post["post_id"]))
        elif ev_type == "like":
            liked_pairs.add((user, post["post_id"]))

        events.append(
            _make_v1_event(
                event_id=f"V1-CLEAN-{idx:05d}",
                event_type=ev_type,
                post=post,
                user_id=user,
                event_ts_ms=cur_ts,
                ingest_ts_ms=cur_ts + rng.randint(200, 3_000),
                omit_version=(idx % 7 == 0),
            )
        )
    return events


def _make_dirty_record(
    kind: int,
    idx: int,
    post: dict[str, Any],
    user_id: str,
    event_ts_ms: int,
    ingest_ts_ms: int,
) -> dict[str, Any] | str | list[Any]:
    """Produce a diverse set of realistic malformed / contract-violating dirty records."""
    variant = kind % 10
    if variant == 0:
        return f'{{"event_id":"DIRTY-JSON-{idx}","broken":'
    if variant == 1:
        return ["not_an_object", idx, post["post_id"]]
    if variant == 2:
        return {
            "event_id": f"DIRTY-VER-{idx}",
            "schema_version": "v3",
            "event_type": "like",
            "post_id": post["post_id"],
            "author_id": post["author_id"],
            "user_id": user_id,
            "event_ts_ms": event_ts_ms,
            "ingest_ts_ms": ingest_ts_ms,
        }
    if variant == 3:
        return {
            "event_id": f"DIRTY-MISSING-{idx}",
            "schema_version": "v1",
            "event_type": "impression",
            "post_id": "",
            "author_id": post["author_id"],
            "user_id": user_id,
            "event_ts_ms": event_ts_ms,
            "ingest_ts_ms": ingest_ts_ms,
        }
    if variant == 4:
        return {
            "event_id": f"DIRTY-TYPE-{idx}",
            "schema_version": "v1",
            "event_type": "super_clap",
            "post_id": post["post_id"],
            "author_id": post["author_id"],
            "user_id": user_id,
            "event_ts_ms": event_ts_ms,
            "ingest_ts_ms": ingest_ts_ms,
        }
    if variant == 5:
        return {
            "event_id": f"DIRTY-TS-{idx}",
            "schema_version": "v1",
            "event_type": "comment",
            "post_id": post["post_id"],
            "author_id": post["author_id"],
            "user_id": user_id,
            "event_ts_ms": -12345,
            "ingest_ts_ms": ingest_ts_ms,
        }
    if variant == 6:
        return {
            "event_id": f"DIRTY-SKEW-{idx}",
            "schema_version": "v1",
            "event_type": "share",
            "post_id": post["post_id"],
            "author_id": post["author_id"],
            "user_id": user_id,
            "event_ts_ms": ingest_ts_ms + MAX_FUTURE_SKEW_MS + 600_000,
            "ingest_ts_ms": ingest_ts_ms,
        }
    if variant == 7:
        return {
            "event_id": f"DIRTY-V2-DWELL-{idx}",
            "schema_version": "v2",
            "event_type": "impression",
            "post_id": post["post_id"],
            "author_id": post["author_id"],
            "user_id": user_id,
            "event_ts_ms": event_ts_ms,
            "ingest_ts_ms": ingest_ts_ms,
            "client_platform": "ios",
            "content_category": post["content_category"],
            "traffic_source": "for_you",
            "dwell_ms": -950,
            "session_id": f"SES-BAD-{idx}",
            "country_code": "US",
        }
    if variant == 8:
        return {
            "event_id": f"DIRTY-V2-PLAT-{idx}",
            "schema_version": "v2",
            "event_type": "like",
            "post_id": post["post_id"],
            "author_id": post["author_id"],
            "user_id": user_id,
            "event_ts_ms": event_ts_ms,
            "ingest_ts_ms": ingest_ts_ms,
            "client_platform": "symbian_os",
            "content_category": post["content_category"],
            "traffic_source": "for_you",
            "dwell_ms": 1200,
            "session_id": f"SES-BAD-{idx}",
            "country_code": "CN",
        }
    return {
        "event_id": f"DIRTY-V2-CC-{idx}",
        "schema_version": "v2",
        "event_type": "share",
        "post_id": post["post_id"],
        "author_id": post["author_id"],
        "user_id": user_id,
        "event_ts_ms": event_ts_ms,
        "ingest_ts_ms": ingest_ts_ms,
        "client_platform": "android",
        "content_category": post["content_category"],
        "traffic_source": "search",
        "dwell_ms": 2200,
        "session_id": "",
        "country_code": "INVALID",
    }


def _generate_workload_with_rng(
    *,
    rng: random.Random,
    catalog: dict[str, Any],
    hours: int,
    events_per_hour: int,
    base_epoch_ms: int,
    v2_start_hour: int,
    late_ratio: float,
    ultra_late_ratio: float,
    duplicate_ratio: float,
    dirty_ratio: float,
    reaction_toggle_ratio: float,
    prefix: str,
) -> dict[str, Any]:
    posts = catalog["posts"]
    post_weights = [p["weight"] for p in posts]
    users = catalog["users"]

    raw_items: list[tuple[int, int, Any]] = []  # (ingest_ts_ms, seq, record)
    authoritative_by_partition: dict[str, list[dict[str, Any]]] = {}
    partitions = [
        epoch_ms_to_partition_hour(base_epoch_ms + h * HOUR_MS) for h in range(hours)
    ]
    for part in partitions:
        authoritative_by_partition[part] = []

    seq = 0
    valid_pool: list[dict[str, Any]] = []
    ultra_late_event_ids: list[str] = []
    late_allowed_event_ids: list[str] = []
    dirty_count = 0
    duplicate_count = 0

    for h in range(hours):
        h_start = base_epoch_ms + h * HOUR_MS
        part = partitions[h]

        for i in range(events_per_hour):
            seq += 1
            post = rng.choices(posts, weights=post_weights, k=1)[0]
            user_id = users[rng.randrange(len(users))]
            event_ts_ms = h_start + rng.randint(1_000, HOUR_MS - 2_000)

            # Decide event type
            roll = rng.random()
            if roll < 0.44:
                ev_type = "impression"
            elif roll < 0.72:
                ev_type = "like"
            elif roll < 0.79:
                ev_type = "unlike"
            elif roll < 0.91:
                ev_type = "comment"
            else:
                ev_type = "share"

            # Determine weak-network delay profile
            delay_roll = rng.random()
            if delay_roll < ultra_late_ratio and h <= max(0, hours - 5):
                # 3h35m .. 4h55m late -> exceeds 3h allowed lateness once later hours arrive
                delay_ms = rng.randint(int(3.6 * HOUR_MS), int(4.9 * HOUR_MS))
                category_tag = "ultra_late"
            elif delay_roll < ultra_late_ratio + late_ratio and h <= max(0, hours - 2):
                # 1h10m .. 2h35m late -> within 3h allowed lateness, triggers CorrectionDelta
                delay_ms = rng.randint(int(1.15 * HOUR_MS), int(2.6 * HOUR_MS))
                category_tag = "late_allowed"
            else:
                # Normal mobile delivery (0.5s .. 4m)
                delay_ms = rng.randint(500, 240_000)
                category_tag = "on_time"

            ingest_ts_ms = event_ts_ms + delay_ms

            # Schema mix: v1 early, progressive migration to v2
            if h < v2_start_hour:
                use_v2 = rng.random() < 0.25
            else:
                use_v2 = rng.random() < 0.78

            event_id = f"{prefix}-H{h:02d}-{seq:06d}"
            if use_v2:
                rec = _make_v2_event(
                    event_id=event_id,
                    event_type=ev_type,
                    post=post,
                    user_id=user_id,
                    event_ts_ms=event_ts_ms,
                    ingest_ts_ms=ingest_ts_ms,
                    rng=rng,
                )
            else:
                rec = _make_v1_event(
                    event_id=event_id,
                    event_type=ev_type,
                    post=post,
                    user_id=user_id,
                    event_ts_ms=event_ts_ms,
                    ingest_ts_ms=ingest_ts_ms,
                    omit_version=(seq % 11 == 0),
                )

            raw_items.append((ingest_ts_ms, seq, rec))
            authoritative_by_partition[part].append(copy.deepcopy(rec))
            valid_pool.append(rec)

            if category_tag == "ultra_late":
                ultra_late_event_ids.append(event_id)
            elif category_tag == "late_allowed":
                late_allowed_event_ids.append(event_id)

        # Inject explicit reaction state-machine scenarios per hour
        toggle_pairs = max(2, int(events_per_hour * reaction_toggle_ratio / 4))
        for t_idx in range(toggle_pairs):
            post = posts[t_idx % 12]  # Focus on top trending posts
            user_id = users[(h * 31 + t_idx) % len(users)]
            base_t = h_start + rng.randint(60_000, HOUR_MS - 300_000)

            scenario = t_idx % 4
            if scenario == 0:
                # Out-of-order: unlike (T2) arrives BEFORE like (T1)!
                seq += 1
                like_id = f"{prefix}-OOO-L-{h:02d}-{t_idx:03d}"
                unlike_id = f"{prefix}-OOO-U-{h:02d}-{t_idx:03d}"
                like_rec = _make_v2_event(
                    event_id=like_id,
                    event_type="like",
                    post=post,
                    user_id=user_id,
                    event_ts_ms=base_t,
                    ingest_ts_ms=base_t + 900_000,  # Arrives 15 min later
                    rng=rng,
                )
                seq += 1
                unlike_rec = _make_v2_event(
                    event_id=unlike_id,
                    event_type="unlike",
                    post=post,
                    user_id=user_id,
                    event_ts_ms=base_t + 45_000,
                    ingest_ts_ms=base_t + 55_000,  # Arrives FIRST!
                    rng=rng,
                )
                for r in (like_rec, unlike_rec):
                    raw_items.append((r["ingest_ts_ms"], seq, r))
                    authoritative_by_partition[part].append(copy.deepcopy(r))
                    valid_pool.append(r)
            elif scenario == 1:
                # Redundant double-like with DIFFERENT event_ids (must count only once!)
                seq += 1
                l1 = _make_v1_event(
                    event_id=f"{prefix}-DBL-L1-{h:02d}-{t_idx:03d}",
                    event_type="like",
                    post=post,
                    user_id=user_id,
                    event_ts_ms=base_t,
                    ingest_ts_ms=base_t + 2_000,
                )
                seq += 1
                l2 = _make_v1_event(
                    event_id=f"{prefix}-DBL-L2-{h:02d}-{t_idx:03d}",
                    event_type="like",
                    post=post,
                    user_id=user_id,
                    event_ts_ms=base_t + 15_000,
                    ingest_ts_ms=base_t + 18_000,
                )
                for r in (l1, l2):
                    raw_items.append((r["ingest_ts_ms"], seq, r))
                    authoritative_by_partition[part].append(copy.deepcopy(r))
                    valid_pool.append(r)
            elif scenario == 2 and h + 1 < hours:
                # Cross-hour like (H) -> unlike (H+1)
                seq += 1
                l_cross = _make_v2_event(
                    event_id=f"{prefix}-XHR-L-{h:02d}-{t_idx:03d}",
                    event_type="like",
                    post=post,
                    user_id=user_id,
                    event_ts_ms=h_start + HOUR_MS - 120_000,
                    ingest_ts_ms=h_start + HOUR_MS - 115_000,
                    rng=rng,
                )
                seq += 1
                next_h_start = base_epoch_ms + (h + 1) * HOUR_MS
                u_cross = _make_v2_event(
                    event_id=f"{prefix}-XHR-U-{h:02d}-{t_idx:03d}",
                    event_type="unlike",
                    post=post,
                    user_id=user_id,
                    event_ts_ms=next_h_start + 90_000,
                    ingest_ts_ms=next_h_start + 95_000,
                    rng=rng,
                )
                raw_items.append((l_cross["ingest_ts_ms"], seq - 1, l_cross))
                authoritative_by_partition[part].append(copy.deepcopy(l_cross))
                raw_items.append((u_cross["ingest_ts_ms"], seq, u_cross))
                authoritative_by_partition[partitions[h + 1]].append(copy.deepcopy(u_cross))
                valid_pool.extend([l_cross, u_cross])
            else:
                # Toggle cycle like -> unlike -> like (net +1)
                for step_i, ev_t in enumerate(("like", "unlike", "like")):
                    seq += 1
                    r = _make_v2_event(
                        event_id=f"{prefix}-TGL-{step_i}-{h:02d}-{t_idx:03d}",
                        event_type=ev_t,
                        post=post,
                        user_id=user_id,
                        event_ts_ms=base_t + step_i * 20_000,
                        ingest_ts_ms=base_t + step_i * 20_000 + 3_000,
                        rng=rng,
                    )
                    raw_items.append((r["ingest_ts_ms"], seq, r))
                    authoritative_by_partition[part].append(copy.deepcopy(r))
                    valid_pool.append(r)

        # Inject dirty/malformed records into stream
        num_dirty = max(1, int(events_per_hour * dirty_ratio))
        for d_idx in range(num_dirty):
            seq += 1
            dirty_count += 1
            post = posts[rng.randrange(len(posts))]
            user_id = users[rng.randrange(len(users))]
            ev_ts = h_start + rng.randint(5_000, HOUR_MS - 5_000)
            ing_ts = ev_ts + rng.randint(1_000, 60_000)
            bad = _make_dirty_record(h * 13 + d_idx, seq, post, user_id, ev_ts, ing_ts)
            raw_items.append((ing_ts, seq, bad))

    # Inject duplicate deliveries (same event_id re-delivered later)
    num_dups = max(1, int(len(valid_pool) * duplicate_ratio))
    for _ in range(num_dups):
        seq += 1
        duplicate_count += 1
        orig = copy.deepcopy(valid_pool[rng.randrange(len(valid_pool))])
        dup_ingest = orig["ingest_ts_ms"] + rng.randint(5_000, 900_000)
        orig["ingest_ts_ms"] = dup_ingest
        raw_items.append((dup_ingest, seq, orig))

    # Sort by ingestion arrival time to simulate live stream broker ordering
    raw_items.sort(key=lambda item: (item[0], item[1]))
    stream_events = [item[2] for item in raw_items]

    return {
        "stream_events": stream_events,
        "authoritative_by_partition": authoritative_by_partition,
        "partitions": partitions,
        "metadata": {
            "hours": hours,
            "events_per_hour": events_per_hour,
            "total_stream_records": len(stream_events),
            "unique_valid_generated": len(valid_pool),
            "duplicate_deliveries_injected": duplicate_count,
            "dirty_records_injected": dirty_count,
            "late_allowed_candidates": len(late_allowed_event_ids),
            "ultra_late_candidates": len(ultra_late_event_ids),
            "partitions": partitions,
        },
    }


def generate_social_workload(
    hours: int = 12,
    events_per_hour: int = 260,
    seed: int = DEFAULT_SEED,
    base_epoch_ms: int = BASE_EPOCH_MS,
    v2_start_hour: int = 2,
    late_ratio: float = 0.18,
    ultra_late_ratio: float = 0.04,
    duplicate_ratio: float = 0.12,
    dirty_ratio: float = 0.08,
    reaction_toggle_ratio: float = 0.12,
) -> dict[str, Any]:
    """Generate deterministic multi-hour weak-network social engagement workload."""
    rng = random.Random(seed)
    catalog = build_social_catalog(seed)
    result = _generate_workload_with_rng(
        rng=rng,
        catalog=catalog,
        hours=hours,
        events_per_hour=events_per_hour,
        base_epoch_ms=base_epoch_ms,
        v2_start_hour=v2_start_hour,
        late_ratio=late_ratio,
        ultra_late_ratio=ultra_late_ratio,
        duplicate_ratio=duplicate_ratio,
        dirty_ratio=dirty_ratio,
        reaction_toggle_ratio=reaction_toggle_ratio,
        prefix="EVT",
    )
    result["metadata"]["seed"] = seed
    return result


def generate_dynamic_random_stream(
    rng: random.Random,
    hours: int = 6,
    events_per_hour: int = 120,
    base_epoch_ms: int | None = None,
) -> dict[str, Any]:
    """Generate non-deterministic live workload from SystemRandom (anti-cheat defense)."""
    dyn_seed = rng.randint(10_000, 999_999_999)
    catalog = build_social_catalog(dyn_seed)
    start_ms = (
        base_epoch_ms
        if base_epoch_ms is not None
        else BASE_EPOCH_MS + rng.randint(24, 240) * HOUR_MS
    )
    return _generate_workload_with_rng(
        rng=rng,
        catalog=catalog,
        hours=hours,
        events_per_hour=events_per_hour,
        base_epoch_ms=start_ms,
        v2_start_hour=1,
        late_ratio=0.22,
        ultra_late_ratio=0.05,
        duplicate_ratio=0.15,
        dirty_ratio=0.10,
        reaction_toggle_ratio=0.15,
        prefix=f"DYN{rng.randint(100, 999)}",
    )
