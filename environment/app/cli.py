"""CLI entrypoint for PulseStream-Social legacy v1 baseline (environment/app)."""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

import psutil

from .idempotent_sink import IdempotentSink
from .models import DEFAULT_SEED
from .replay_gen import generate_clean_v1_stream


def run_legacy_benchmark(db_path: Path, count: int, seed: int) -> dict:
    proc = psutil.Process()
    t0 = time.perf_counter()
    sink = IdempotentSink(db_path)
    events = generate_clean_v1_stream(count=count, seed=seed)
    res = sink.ingest_raw_batch(events)
    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    rss_mb = round(proc.memory_info().rss / (1024 * 1024), 2)
    return {
        "pipeline_mode": "legacy_v1_baseline",
        "events_ingested": res.accepted_new,
        "journal_mode": sink.get_journal_mode(),
        "v2_supported": False,
        "dlq_isolated": 0,
        "late_folded": 0,
        "backfill_supported": False,
        "discrepancy_count": -1,
        "elapsed_ms": elapsed_ms,
        "rss_end_mb": rss_mb,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m app.cli",
        description="PulseStream-Social legacy v1 baseline CLI",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    bm = sub.add_parser("benchmark", help="Run baseline benchmark snapshot")
    bm.add_argument("--db", required=True, help="SQLite database path")
    bm.add_argument("--hours", type=int, default=12)
    bm.add_argument("--events-per-hour", type=int, default=260)
    bm.add_argument("--seed", type=int, default=DEFAULT_SEED)

    bf = sub.add_parser("backfill", help="Atomic partition backfill (M4)")
    bf.add_argument("--db", required=True)
    bf.add_argument("--partitions", required=True)

    rc = sub.add_parser("reconcile", help="Reconcile streaming vs offline (M4)")
    rc.add_argument("--db", required=True)

    args = parser.parse_args(argv)
    if args.command == "benchmark":
        out = run_legacy_benchmark(Path(args.db), count=120, seed=args.seed)
        print(json.dumps(out, indent=2))
        return 0
    raise NotImplementedError(f"M4 CLI subcommand {args.command!r} is not implemented in baseline")


if __name__ == "__main__":
    raise SystemExit(main())
