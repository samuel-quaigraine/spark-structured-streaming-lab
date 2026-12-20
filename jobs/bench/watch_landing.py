#!/usr/bin/env python3
"""Read-only watcher on ./landing to catch non-atomic in-place file writes (H5).

Polls directory entries without modifying or locking files. Detects:
1. Simultaneous presence of `.events_X.csv.partial` and `events_X.csv` (occurs only during non-atomic copyfile before unlink, never on atomic rename).
2. `events_X.csv` observed at size 0 or growing size between first sight and settled state.
"""
from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", type=Path, default=Path("./landing"))
    ap.add_argument("--seconds", type=float, default=1230.0)
    ap.add_argument("--out", type=Path, default=Path("./evidence/phase1_atomic_watch.json"))
    args = ap.parse_args()

    args.dir.mkdir(parents=True, exist_ok=True)
    baseline = {e.name for e in os.scandir(args.dir) if e.name.startswith("events_") and e.name.endswith(".csv")}
    first_seen: dict[str, dict] = {}
    coexisted_partial: set[str] = set()
    size_grew: dict[str, dict] = {}

    deadline = time.monotonic() + args.seconds
    polls = 0
    while time.monotonic() < deadline:
        polls += 1
        try:
            entries = list(os.scandir(args.dir))
        except OSError:
            continue
        names = {e.name: e for e in entries}
        for name, entry in names.items():
            if not (name.startswith("events_") and name.endswith(".csv")):
                continue
            if name in baseline:
                continue
            partial_name = f".{name}.partial"
            if partial_name in names:
                coexisted_partial.add(name)
            try:
                sz = entry.stat().st_size
            except OSError:
                continue
            if name not in first_seen:
                first_seen[name] = {"first_size": sz, "seen_at": time.time()}
            elif sz > first_seen[name]["first_size"]:
                size_grew[name] = {
                    "first_size": first_seen[name]["first_size"],
                    "later_size": sz,
                }
        time.sleep(0.0003)

    settled_sizes = {}
    for name in first_seen:
        p = args.dir / name
        if p.exists():
            settled_sizes[name] = p.stat().st_size
            if settled_sizes[name] > first_seen[name]["first_size"]:
                size_grew[name] = {
                    "first_size": first_seen[name]["first_size"],
                    "later_size": settled_sizes[name],
                }

    non_atomic = sorted(coexisted_partial | set(size_grew.keys()))
    report = {
        "watched_seconds": args.seconds,
        "polls": polls,
        "new_files_observed": len(first_seen),
        "coexisted_with_partial": sorted(coexisted_partial),
        "size_grew_after_first_sight": size_grew,
        "non_atomic_files_detected": non_atomic,
        "non_atomic_count": len(non_atomic),
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"watched {len(first_seen)} new files over {polls} polls; detected {len(non_atomic)} non-atomic writes")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
