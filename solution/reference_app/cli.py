"""M4 CLI entrypoint & end-to-end benchmark runner for PulseStream-Social (solution/reference_app)."""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path
from typing import Any

import psutil

from .backfill_runner import BackfillRunner
from .idempotent_sink import IdempotentSink
from .models import DEFAULT_SEED
from .replay_gen import generate_social_workload


def run_benchmark(
    db_path: Path,
    hours: int = 12,
    events_per_hour: int = 260,
    seed: int = DEFAULT_SEED,
) -> dict[str, Any]:
    """Execute end-to-end 12h streaming ingest, duplicate replay, atomic backfill & reconciliation."""
    proc = psutil.Process()
    t0 = time.perf_counter()

    workload = generate_social_workload(
        hours=hours,
        events_per_hour=events_per_hour,
        seed=seed,
    )
    stream_events = workload["stream_events"]
    partitions = workload["partitions"]
    auth_by_part = workload["authoritative_by_partition"]

    sink = IdempotentSink(db_path)

    # 1. Stream ingestion in micro-batches (simulating Kafka consumer poll batches)
    batch_size = 200
    total_accepted = 0
    total_dups = 0
    total_dlq_malformed = 0
    total_dlq_late = 0
    total_late_folded = 0
    total_deltas = 0

    for i in range(0, len(stream_events), batch_size):
        res = sink.ingest_raw_batch(stream_events[i : i + batch_size])
        total_accepted += res.accepted_new
        total_dups += res.duplicates_skipped
        total_dlq_malformed += res.dlq_malformed
        total_dlq_late += res.dlq_late_dropped
        total_late_folded += res.late_folded
        total_deltas += res.correction_deltas_emitted

    # 2. Full duplicate replay pass to prove idempotency (must insert 0 new events)
    replay_res = sink.ingest_raw_batch(stream_events[:400])

    # 3. Streaming reconciliation BEFORE backfill
    runner = BackfillRunner(db_path)
    pre_reconcile = runner.reconcile_partitions()

    # 4. Atomic partition backfill over the first 3 hourly partitions (recovering ultra-late stragglers)
    backfill_targets = partitions[: min(3, len(partitions))]
    backfill_source: list[dict[str, Any]] = []
    for p in backfill_targets:
        backfill_source.extend(auth_by_part[p])

    bf_report = runner.backfill_partitions(
        target_partitions=backfill_targets,
        raw_source_events=backfill_source,
        run_id=f"BF-BM-{seed}",
    )

    # 5. Full reconciliation AFTER backfill across ALL partitions
    post_reconcile = runner.reconcile_partitions()

    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    events_per_sec = round(len(stream_events) / max(elapsed_ms / 1000.0, 1e-6), 2)
    rss_end_mb = round(proc.memory_info().rss / (1024 * 1024), 2)

    all_metrics = sink.get_hourly_metrics()
    total_impressions = sum(m.impression_count for m in all_metrics)
    total_effective_likes = sum(m.like_count for m in all_metrics)
    total_effective_unlikes = sum(m.unlike_count for m in all_metrics)
    total_net_likes = sum(m.net_likes for m in all_metrics)
    total_comments = sum(m.comment_count for m in all_metrics)
    total_shares = sum(m.share_count for m in all_metrics)
    total_score_pts = sum(m.score_pts for m in all_metrics)

    return {
        "pipeline_mode": "pulsestream_v2_refactored",
        "seed": seed,
        "hours": hours,
        "partitions_count": len(partitions),
        "raw_stream_records": len(stream_events),
        "stream_accepted_new": total_accepted,
        "stream_duplicates_skipped": total_dups,
        "stream_dlq_malformed": total_dlq_malformed,
        "stream_dlq_late_dropped": total_dlq_late,
        "stream_late_folded": total_late_folded,
        "correction_deltas_emitted": total_deltas,
        "replay_accepted_new": replay_res.accepted_new,
        "pre_backfill_discrepancies": pre_reconcile.discrepancy_count,
        "backfill_targets": backfill_targets,
        "backfill_status": bf_report.status,
        "backfill_late_recovered": bf_report.late_recovered_count,
        "backfill_rows_replaced": bf_report.rows_replaced,
        "post_backfill_discrepancies": post_reconcile.discrepancy_count,
        "post_backfill_consistent": post_reconcile.is_consistent,
        "post_backfill_checksum": post_reconcile.offline_checksum,
        "journal_mode": sink.get_journal_mode(),
        "total_accepted_events_in_db": sink.get_accepted_event_count(),
        "total_impressions": total_impressions,
        "total_effective_likes": total_effective_likes,
        "total_effective_unlikes": total_effective_unlikes,
        "total_net_likes": total_net_likes,
        "total_comments": total_comments,
        "total_shares": total_shares,
        "total_score_pts": total_score_pts,
        "elapsed_ms": elapsed_ms,
        "events_per_sec": events_per_sec,
        "rss_end_mb": rss_end_mb,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m app.cli",
        description="PulseStream-Social refactored streaming/backfill data pipeline CLI",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    ing = sub.add_parser("ingest", help="Run synthetic streaming ingestion into SQLite WAL sink")
    ing.add_argument("--db", required=True)
    ing.add_argument("--hours", type=int, default=12)
    ing.add_argument("--events-per-hour", type=int, default=260)
    ing.add_argument("--seed", type=int, default=DEFAULT_SEED)

    bf = sub.add_parser("backfill", help="Run atomic historical partition backfill")
    bf.add_argument("--db", required=True)
    bf.add_argument("--partitions", required=True, help="Comma-separated partition_hour list")
    bf.add_argument("--hours", type=int, default=12)
    bf.add_argument("--events-per-hour", type=int, default=260)
    bf.add_argument("--seed", type=int, default=DEFAULT_SEED)
    bf.add_argument("--run-id", default=None)

    rc = sub.add_parser("reconcile", help="Reconcile streaming tables against offline recomputation")
    rc.add_argument("--db", required=True)
    rc.add_argument("--partitions", default=None, help="Optional comma-separated partition_hour list")

    bm = sub.add_parser("benchmark", help="Run full 12-hour end-to-end benchmark & reconciliation")
    bm.add_argument("--db", required=True)
    bm.add_argument("--hours", type=int, default=12)
    bm.add_argument("--events-per-hour", type=int, default=260)
    bm.add_argument("--seed", type=int, default=DEFAULT_SEED)

    args = parser.parse_args(argv)
    if args.command == "ingest":
        wl = generate_social_workload(
            hours=args.hours, events_per_hour=args.events_per_hour, seed=args.seed
        )
        sink = IdempotentSink(args.db)
        res = sink.ingest_raw_batch(wl["stream_events"])
        print(json.dumps(res.__dict__, indent=2))
        return 0

    if args.command == "backfill":
        parts = [p.strip() for p in args.partitions.split(",") if p.strip()]
        wl = generate_social_workload(
            hours=args.hours, events_per_hour=args.events_per_hour, seed=args.seed
        )
        src: list[dict[str, Any]] = []
        for p in parts:
            src.extend(wl["authoritative_by_partition"].get(p, []))
        runner = BackfillRunner(args.db)
        rep = runner.backfill_partitions(parts, src, run_id=args.run_id)
        print(json.dumps(rep.__dict__, indent=2))
        return 0

    if args.command == "reconcile":
        parts = (
            [p.strip() for p in args.partitions.split(",") if p.strip()]
            if args.partitions
            else None
        )
        runner = BackfillRunner(args.db)
        rep = runner.reconcile_partitions(parts)
        print(json.dumps(rep.__dict__, indent=2))
        return 0

    if args.command == "benchmark":
        out = run_benchmark(
            Path(args.db),
            hours=args.hours,
            events_per_hour=args.events_per_hour,
            seed=args.seed,
        )
        print(json.dumps(out, indent=2))
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
