#!/usr/bin/env python3
"""Simpler non-Spark Python + psycopg folder polling design (`math_model.md` §3, Phase 3).

Purpose:
  Gives the developer's proposed folder-polling script a genuinely fair, apples-to-apples
  hearing against Spark Structured Streaming at identical rates, validation rules, and
  bulk PostgreSQL transactions (`write_batch.commit_microbatch`), recording per-cycle
  `(n_rows, duration_ms)` so we fit `(a_script, b_script, c_script)` for the Spark ADR.
Inputs:
  `--poll-seconds` (P), `--run-seconds`, `--query-id`, `LANDING_DIR`, PostgreSQL env vars.
Outputs:
  Commits to the same PostgreSQL tables and writes cycle timings to `--progress-out`.
Edge cases handled:
  Ignores hidden `.partial` files, limits batch size via `--max-files` under backlog,
  survives headerless/13-col/malformed CSVs identically via `feed_schema.validate_fields`.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from config import Settings, connect_db, get_logger, load_settings
from feed_schema import (
    CSV_COLUMN_NAMES,
    QuarantinedRow,
    ValidEvent,
    is_header_fields,
    parse_csv_line,
    validate_fields,
)
from write_batch import commit_microbatch


def _fetch_committed_files(settings: Settings) -> set[str]:
    with connect_db(settings) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT source_file FROM ingest_log")
            return {r[0] for r in cur.fetchall()}


def _next_batch_id(settings: Settings, query_id: str) -> int:
    with connect_db(settings) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COALESCE(MAX(batch_id), -1) + 1 FROM processed_batches WHERE query_id = %s",
                (query_id,),
            )
            return int(cur.fetchone()[0])


def _parse_files(files: list[Path], late_threshold_s: int) -> tuple[list[ValidEvent], list[QuarantinedRow], dict]:
    valid_rows: list[ValidEvent] = []
    quar_rows: list[QuarantinedRow] = []
    file_landed: dict[str, dt.datetime] = {}

    for p in files:
        landed = dt.datetime.fromtimestamp(p.stat().st_mtime, tz=dt.timezone.utc)
        file_landed[p.name] = landed
        lines = p.read_text(encoding="utf-8").splitlines()
        data_idx = 0
        for raw_idx, line in enumerate(lines):
            parsed = parse_csv_line(line)
            if raw_idx == 0 and is_header_fields(parsed):
                continue
            data_idx += 1
            padded: list[str | None] = [
                parsed[i] if i < len(parsed) else None for i in range(len(CSV_COLUMN_NAMES))
            ]
            if len(parsed) > len(CSV_COLUMN_NAMES):
                padded[-1] = parsed[len(CSV_COLUMN_NAMES) - 1]
            outcome = validate_fields(
                fields=padded,
                source_file=p.name,
                source_row_num=data_idx,
                landed_at=landed,
                late_threshold_seconds=late_threshold_s,
                raw_payload=line,
            )
            if isinstance(outcome, ValidEvent):
                valid_rows.append(outcome)
            else:
                quar_rows.append(outcome)
    return valid_rows, quar_rows, file_landed


def run_poller(settings: Settings, args: argparse.Namespace) -> int:
    logger = get_logger("simple_poller", settings.log_file)
    committed = _fetch_committed_files(settings)
    batch_id = _next_batch_id(settings, args.query_id)
    deadline = time.monotonic() + args.run_seconds if args.run_seconds > 0 else float("inf")
    args.progress_out.parent.mkdir(parents=True, exist_ok=True)

    landing_dir = Path(args.landing_dir) if args.landing_dir else settings.landing_dir
    while time.monotonic() < deadline:
        t_cycle = time.perf_counter()
        t_list0 = time.perf_counter()
        all_files = sorted(landing_dir.glob("events_*.csv")) if landing_dir.exists() else []
        list_ms = round((time.perf_counter() - t_list0) * 1000.0, 2)
        pending = [p for p in all_files if p.name not in committed][: args.max_files]

        if pending:
            valid_rows, quar_rows, file_landed = _parse_files(pending, settings.late_threshold_seconds)
            res = commit_microbatch(
                settings=settings,
                query_id=args.query_id,
                batch_id=batch_id,
                valid_rows=valid_rows,
                quarantined_rows=quar_rows,
                file_landed_times=file_landed,
            )
            committed.update(file_landed.keys())
            cycle_ms = round((time.perf_counter() - t_cycle) * 1000.0, 2)
            rec = {
                "timestamp_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
                "query_id": args.query_id,
                "batch_id": batch_id,
                "folder_file_count": len(all_files),
                "files_processed": len(pending),
                "numInputRows": res["input_rows"],
                "list_ms": list_ms,
                "db_ms": res["duration_ms"],
                "batchDuration": cycle_ms,
            }
            with args.progress_out.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(rec) + "\n")
            logger.info(
                "step=poller_batch batch_id=%d files=%d rows=%d list_ms=%.2f total_ms=%.2f",
                batch_id, len(pending), res["input_rows"], list_ms, cycle_ms,
            )
            batch_id += 1

        if args.once:
            break
        elapsed = time.perf_counter() - t_cycle
        sleep_s = max(0.0, args.poll_seconds - elapsed)
        if time.monotonic() + sleep_s >= deadline:
            break
        time.sleep(sleep_s)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="Non-Spark Python folder polling comparator.")
    ap.add_argument("--poll-seconds", type=float, default=5.0, help="Polling period P in seconds")
    ap.add_argument("--max-files", type=int, default=200)
    ap.add_argument("--query-id", default="simple_poller_v1")
    ap.add_argument("--run-seconds", type=float, default=0.0)
    ap.add_argument("--landing-dir", default="", help="Optional override of LANDING_DIR for isolated benchmarks")
    ap.add_argument("--once", action="store_true", help="Run one polling cycle and exit")
    ap.add_argument("--progress-out", type=Path, default=Path("./evidence/simple_poller_progress.jsonl"))
    args = ap.parse_args()
    return run_poller(load_settings(), args)


if __name__ == "__main__":
    raise SystemExit(main())
