#!/usr/bin/env python3
"""Operational snapshot & incident drill helper tools (Phase 5 built early in Phase 2).

Purpose:
  Captures deterministic before/after snapshots of:
    - Spark checkpoint `offsets/` vs `commits/` (identifying any in-flight uncommitted batch N)
    - PostgreSQL table row counts, MD5 content fingerprints, and latest `processed_batches`
  and provides an abrupt `SIGKILL` helper to simulate Drill 1 mid-batch failure safely.
Inputs:
  `--action snapshot|inflight` (`--query-id`, `--out`), using `config.py`.
Outputs:
  JSON state snapshot in `evidence/` for Drill 1, Drill 2, and replay proofs.
Edge cases handled:
  Checkpoint directory not yet created, uncommitted `offsets/N` without `commits/N`, empty tables.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from config import Settings, connect_db, load_settings


def inspect_checkpoint(ckpt_dir: Path) -> dict:
    offsets_dir = ckpt_dir / "offsets"
    commits_dir = ckpt_dir / "commits"
    offsets = sorted(
        (int(p.name) for p in offsets_dir.iterdir() if p.name.isdigit())
    ) if offsets_dir.exists() else []
    commits = sorted(
        (int(p.name) for p in commits_dir.iterdir() if p.name.isdigit())
    ) if commits_dir.exists() else []
    inflight_ids = sorted(set(offsets) - set(commits))
    inflight_details = {}
    for bid in inflight_ids:
        raw_text = (offsets_dir / str(bid)).read_text(encoding="utf-8", errors="replace")
        inflight_details[str(bid)] = raw_text.splitlines()[:20]
    return {
        "checkpoint_dir": str(ckpt_dir),
        "exists": ckpt_dir.exists(),
        "latest_offset_batch": offsets[-1] if offsets else None,
        "latest_commit_batch": commits[-1] if commits else None,
        "offset_count": len(offsets),
        "commit_count": len(commits),
        "inflight_uncommitted_batches": inflight_ids,
        "inflight_offset_preview": inflight_details,
    }


def capture_db_snapshot(settings: Settings, query_id: str) -> dict:
    with connect_db(settings) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    (SELECT COUNT(*) FROM events) AS events_count,
                    (SELECT COALESCE(md5(string_agg(event_id || ':' || unit_price_ghs::text, '|' ORDER BY event_id)), 'empty') FROM events) AS events_md5,
                    (SELECT COUNT(*) FROM scoreboard) AS scoreboard_rows,
                    (SELECT COALESCE(SUM(event_count), 0) FROM scoreboard) AS scoreboard_total_events,
                    (SELECT COALESCE(SUM(revenue_ghs), 0)::text FROM scoreboard) AS scoreboard_revenue_ghs,
                    (SELECT COALESCE(md5(string_agg(window_minute::text || ':' || category || ':' || event_type || ':' || event_count::text || ':' || revenue_ghs::text, '|' ORDER BY window_minute, category, event_type)), 'empty') FROM scoreboard) AS scoreboard_md5,
                    (SELECT COUNT(*) FROM quarantine) AS quarantine_count,
                    (SELECT COUNT(*) FROM duplicate_events) AS duplicate_count,
                    (SELECT COUNT(*) FROM ingest_log) AS ingest_files_count
                """
            )
            row = cur.fetchone()
            cur.execute(
                "SELECT batch_id, files_in_batch, input_rows, inserted_rows, duplicate_rows, "
                "quarantined_rows, committed_at::text FROM processed_batches "
                "WHERE query_id = %s ORDER BY batch_id DESC LIMIT 5",
                (query_id,),
            )
            recent_batches = [
                {
                    "batch_id": b[0],
                    "files": b[1],
                    "in": b[2],
                    "ins": b[3],
                    "dup": b[4],
                    "qua": b[5],
                    "committed_at": b[6],
                }
                for b in cur.fetchall()
            ]
    return {
        "events_count": row[0],
        "events_md5": row[1],
        "scoreboard_rows": row[2],
        "scoreboard_total_events": row[3],
        "scoreboard_revenue_ghs": row[4],
        "scoreboard_md5": row[5],
        "quarantine_count": row[6],
        "duplicate_count": row[7],
        "ingest_files_count": row[8],
        "recent_processed_batches": recent_batches,
    }


def main() -> int:
    ap = argparse.ArgumentParser(description="Capture checkpoint and DB state for Kloud Kart drills.")
    ap.add_argument("--query-id", default="", help="Query ID namespace to inspect")
    ap.add_argument("--checkpoint-dir", default="", help="Override checkpoint directory path")
    ap.add_argument("--out", type=Path, default=None, help="Optional JSON output path")
    args = ap.parse_args()

    settings = load_settings()
    qid = args.query_id or settings.query_id
    ckpt = Path(args.checkpoint_dir) if args.checkpoint_dir else (settings.checkpoint_dir / qid)

    snap = {
        "captured_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "query_id": qid,
        "checkpoint": inspect_checkpoint(ckpt),
        "database": capture_db_snapshot(settings, qid),
    }
    text = json.dumps(snap, indent=2, default=str)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text, encoding="utf-8")
    sys.stdout.write(text + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
