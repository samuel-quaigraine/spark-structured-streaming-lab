#!/usr/bin/env python3
"""Latency analyzer and linear model fitter D(n) = a + b*n + c*N(t) (`measure-latency`).

Purpose:
  Summarizes per-file landed-to-queryable freshness (`p50`, `p95`, `max`, and linear drift
  slope `dL/dt`) from PostgreSQL `ingest_log` over any scenario time window, fits batch
  cost parameters `a` (s), `b` (s/row), and folder-listing drift `c` (s/file) from JSONL
  progress events, computes theoretical capacity `lambda_star = (1 - 2a/30) / b`, and
  appends auditable rows to `evidence/measurements.csv` stating CPU, memory, and load.
Inputs:
  PostgreSQL `ingest_log`, progress JSONL (`--progress-jsonl`), scenario metadata flags.
Outputs:
  Appends to `evidence/measurements.csv` and writes detailed JSON fit to `--json-out`.
Edge cases handled:
  Single-point or constant-x regressions (zero variance guarded), empty batches filtered
  when fitting `D(n)`, Spark progress JSON vs `simple_poller` JSON schema differences.
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import math
from pathlib import Path

from config import Settings, connect_db, load_settings

MEASUREMENTS_HEADER = [
    "timestamp_utc",
    "scenario",
    "engine",
    "rate_asked_eps",
    "rate_achieved_eps",
    "rate_processed_eps",
    "files_committed",
    "rows_committed",
    "freshness_p50_s",
    "freshness_p95_s",
    "freshness_max_s",
    "freshness_slope_s_per_min",
    "fit_a_s",
    "fit_b_ms_per_row",
    "fit_c_ms_per_file",
    "predicted_lambda_star_eps",
    "cpu",
    "mem",
    "concurrent_load",
    "notes",
]

# Empirical mean rows/file for cohort_1 when Spark progress JSON omits explicit file counts.
ROWS_PER_FILE_ESTIMATE = 80.8


def ols_fit(xs: list[float], ys: list[float]) -> tuple[float, float, float]:
    """Return (intercept, slope, r_squared) for ordinary least squares y = intercept + slope*x."""
    n = len(xs)
    if n < 2:
        return (ys[0] if ys else 0.0), 0.0, 0.0
    mx = sum(xs) / n
    my = sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    if sxx <= 1e-12:
        return my, 0.0, 0.0
    sxy = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    slope = sxy / sxx
    intercept = my - slope * mx
    syy = sum((y - my) ** 2 for y in ys)
    ss_res = sum((y - (intercept + slope * x)) ** 2 for x, y in zip(xs, ys))
    r2 = max(0.0, 1.0 - (ss_res / syy)) if syy > 1e-12 else 1.0
    return intercept, slope, r2


def quantile(sorted_vals: list[float], q: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(math.ceil(q * len(sorted_vals))) - 1))
    return round(sorted_vals[idx], 4)


def fit_progress_jsonl(progress_path: Path, start_files_offset: int = 0) -> dict:
    """Fit D(n) = a + b*n (in seconds) and listing drift c (seconds/file) from JSONL."""
    if not progress_path.exists():
        return {"batches": 0, "a_s": 0.0, "b_s": 0.0, "r2_dn": 0.0, "c_s_per_file": 0.0, "r2_drift": 0.0}

    ns: list[float] = []
    ds_sec: list[float] = []
    file_counts: list[float] = []
    list_secs: list[float] = []
    cum_files = float(start_files_offset)

    for lineno, raw in enumerate(progress_path.read_text(encoding="utf-8").splitlines(), start=1):
        if not raw.strip():
            continue
        rec = json.loads(raw)
        if not isinstance(rec, dict):
            raise ValueError(f"Malformed progress record at {progress_path}:{lineno}: expected JSON object")
        raw_rows = rec.get("numInputRows")
        raw_dur = rec.get("batchDuration")
        if raw_rows is None or raw_dur is None:
            continue
        if isinstance(raw_rows, bool) or not isinstance(raw_rows, (int, float)):
            raise ValueError(f"Invalid numInputRows at {progress_path}:{lineno}: {raw_rows!r}")
        if isinstance(raw_dur, bool) or not isinstance(raw_dur, (int, float)):
            raise ValueError(f"Invalid batchDuration at {progress_path}:{lineno}: {raw_dur!r}")
        n_rows = int(raw_rows)
        if n_rows <= 0:
            continue
        dur_ms = float(raw_dur)
        ns.append(float(n_rows))
        ds_sec.append(dur_ms / 1000.0)

        if "folder_file_count" in rec:
            file_counts.append(float(rec["folder_file_count"]))
            list_secs.append(float(rec.get("list_ms", 0.0)) / 1000.0)
        elif "durationMs" in rec:
            if "files_in_batch" in rec:
                cum_files += float(rec["files_in_batch"])
            else:
                # Fallback estimate when Spark StreamingQueryProgress omits per-batch file counts.
                cum_files += max(1.0, round(n_rows / ROWS_PER_FILE_ESTIMATE))
            latest_off_ms = float(rec["durationMs"].get("latestOffset", 0.0))
            file_counts.append(cum_files)
            list_secs.append(latest_off_ms / 1000.0)

    a_s, b_s, r2_dn = ols_fit(ns, ds_sec)
    a0_list, c_s, r2_c = ols_fit(file_counts, list_secs)
    lam_star = round((1.0 - (2.0 * a_s / 30.0)) / b_s, 2) if (b_s > 1e-9 and 2.0 * a_s < 30.0) else None
    return {
        "batches": len(ns),
        "a_s": round(max(0.0, a_s), 5),
        "b_s": round(max(0.0, b_s), 7),
        "b_ms_per_row": round(max(0.0, b_s) * 1000.0, 5),
        "r2_dn": round(r2_dn, 4),
        "list_a0_s": round(a0_list, 5),
        "c_s_per_file": round(c_s, 7),
        "c_ms_per_file": round(c_s * 1000.0, 5),
        "r2_drift": round(r2_c, 4),
        "predicted_lambda_star_eps": lam_star,
    }


def summarize_ingest_window(
    settings: Settings, query_id: str, since_utc: str | None = None
) -> dict:
    sql = """
        SELECT
            EXTRACT(EPOCH FROM landed_at)::float8 AS landed_ep,
            EXTRACT(EPOCH FROM committed_at)::float8 AS committed_ep,
            freshness_seconds,
            total_rows
        FROM ingest_log
        WHERE query_id = %s
          AND (%s::timestamptz IS NULL OR landed_at >= %s::timestamptz)
        ORDER BY landed_at
    """
    with connect_db(settings) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, (query_id, since_utc, since_utc))
            rows = cur.fetchall()

    if not rows:
        return {
            "files": 0, "rows": 0, "p50_s": 0.0, "p95_s": 0.0, "max_s": 0.0,
            "slope_s_per_min": 0.0, "rate_processed_eps": 0.0,
        }

    t0 = rows[0][0]
    xs_min = [(r[0] - t0) / 60.0 for r in rows]
    fresh = [float(r[2]) for r in rows]
    fresh_sorted = sorted(fresh)
    _, slope_per_min, _ = ols_fit(xs_min, fresh)
    total_rows = sum(int(r[3]) for r in rows)
    span_commit_s = max(rows[-1][1] - rows[0][1], 1e-3)
    return {
        "files": len(rows),
        "rows": total_rows,
        "p50_s": quantile(fresh_sorted, 0.50),
        "p95_s": quantile(fresh_sorted, 0.95),
        "max_s": round(fresh_sorted[-1], 4),
        "slope_s_per_min": round(slope_per_min, 4),
        "rate_processed_eps": round(total_rows / span_commit_s, 2),
        "series": [
            {"elapsed_min": round(xm, 3), "freshness_s": round(fr, 4), "rows": int(rw[3])}
            for xm, fr, rw in zip(xs_min, fresh, rows)
        ],
    }


def main() -> int:
    ap = argparse.ArgumentParser(description="Summarize freshness, fit D=a+b*n, and log measurements.")
    ap.add_argument("--scenario", required=True)
    ap.add_argument("--engine", default="spark_4.1.3")
    ap.add_argument("--query-id", required=True)
    ap.add_argument("--since-utc", default=None)
    ap.add_argument("--rate-asked", type=float, default=27.0)
    ap.add_argument("--rate-achieved", type=float, default=0.0)
    ap.add_argument("--progress-jsonl", type=Path, required=True)
    ap.add_argument("--start-files-offset", type=int, default=0)
    ap.add_argument("--notes", default="")
    ap.add_argument("--csv-out", type=Path, default=Path("./evidence/measurements.csv"))
    ap.add_argument("--json-out", type=Path, default=None)
    args = ap.parse_args()

    settings = load_settings()
    win = summarize_ingest_window(settings, args.query_id, args.since_utc)
    fit = fit_progress_jsonl(args.progress_jsonl, args.start_files_offset)
    now_iso = dt.datetime.now(dt.timezone.utc).isoformat()
    achieved = args.rate_achieved if args.rate_achieved > 0 else win["rate_processed_eps"]

    args.csv_out.parent.mkdir(parents=True, exist_ok=True)
    write_hdr = not args.csv_out.exists()
    with args.csv_out.open("a", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        if write_hdr:
            w.writerow(MEASUREMENTS_HEADER)
        w.writerow([
            now_iso, args.scenario, args.engine, args.rate_asked, achieved,
            win["rate_processed_eps"], win["files"], win["rows"],
            win["p50_s"], win["p95_s"], win["max_s"], win["slope_s_per_min"],
            fit["a_s"], fit["b_ms_per_row"], fit["c_ms_per_file"],
            "" if fit["predicted_lambda_star_eps"] is None else fit["predicted_lambda_star_eps"],
            "2 CPU", "4 GiB (driver 2 GiB)", "Lab 05A stopped", args.notes,
        ])

    summary = {"timestamp_utc": now_iso, "scenario": args.scenario, "engine": args.engine, "window": win, "fit": fit}
    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps({k: v for k, v in summary.items() if k != "window"} | {"window_summary": {k: v for k, v in win.items() if k != "series"}}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
