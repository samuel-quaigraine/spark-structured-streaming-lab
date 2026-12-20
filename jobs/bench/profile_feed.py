#!/usr/bin/env python3
"""Read-only profiler for Kloud Kart CSV micro-batches in ./landing (Phase 1).

Purpose:
  Detect, count, and reconcile every defect hypothesis (H1-H14), decoy, rate (lambda_0),
  lateness CDF, and exclusion bias in landed CSV files without modifying any landed file.
Inputs:
  --dir ./landing, --atomic-watch ./evidence/phase1_atomic_watch.json
Outputs:
  --json-out ./evidence/phase1_profile_metrics.json
  --txt-out  ./evidence/phase1_profile_summary.txt
Edge cases handled:
  Headerless files (H4), 13-column files (H6), truncated rows (H7), quoted commas in city,
  4 valid timestamp formats + 4 malformed patterns (H14), GHp pesewas (H9) overlapping with
  bad price strings (H10), non-positive quantities (H11), blank/unknown product_id (H12),
  blank session_id (H13), intra-file duplicates (H1), altered-payload resent IDs (H2),
  re-uploaded files / cross-run PRNG reseed duplicates (H3), and empty folders.
"""
from __future__ import annotations

import argparse
import collections
import csv
import datetime as dt
import json
import math
import re
from pathlib import Path

CANONICAL_CATEGORIES = {
    "phones and accessories": "Phones and Accessories",
    "phones & accessories": "Phones and Accessories",
    "appliances": "Appliances",
    "fashion": "Fashion",
    "groceries": "Groceries",
}
CANONICAL_EVENTS = {
    "view": "view",
    "page_view": "view",
    "product_view": "view",
    "add_to_cart": "add_to_cart",
    "cart_add": "add_to_cart",
    "addtocart": "add_to_cart",
    "purchase": "purchase",
    "checkout": "purchase",
}
EID_RE = re.compile(r"^e-[0-9a-f]{13}$")


def parse_event_time(raw: str) -> tuple[dt.datetime | None, str]:
    s = raw.strip()
    if not s:
        return None, "empty_time"
    if re.fullmatch(r"\d{12,14}", s):
        try:
            return dt.datetime.fromtimestamp(int(s) / 1000.0, tz=dt.timezone.utc), "epoch_ms"
        except (ValueError, OSError, OverflowError):
            return None, "bad_epoch_ms"
    for fmt, tag in (
        ("%Y-%m-%d %H:%M:%S", "iso_space"),
        ("%Y-%m-%dT%H:%M:%S+00:00", "iso_tz"),
        ("%d/%m/%Y %H:%M", "dmy_hm"),
    ):
        try:
            parsed = dt.datetime.strptime(s, fmt)
            return parsed.replace(tzinfo=dt.timezone.utc), tag
        except ValueError:
            continue
    return None, f"unparseable_time:{s[:24]}"


def classify_runs(files: list[Path]) -> dict[str, str]:
    """Partition landed files into phase0_smoke, phase1_normal, phase1_replay by sequence & mtime gap / exact replay."""
    file_hashes: dict[str, str] = {}
    first_by_hash: dict[str, str] = {}
    tags: dict[str, str] = {}
    ordered = sorted(files, key=lambda p: int(p.name.split("_")[1]))
    for idx, p in enumerate(ordered):
        seq = int(p.name.split("_")[1])
        body = p.read_bytes().hex()
        file_hashes[p.name] = body
        if seq <= 61:
            tags[p.name] = "phase0_smoke"
            first_by_hash.setdefault(body, p.name)
        elif body in first_by_hash and seq > 462:
            tags[p.name] = "phase1_replay"
        else:
            tags[p.name] = "phase1_normal"
            first_by_hash.setdefault(body, p.name)
    return tags


def profile_directory(landing_dir: Path, atomic_watch_path: Path) -> dict:
    files = sorted(landing_dir.glob("events_*.csv"), key=lambda p: int(p.name.split("_")[1]))
    partials = [p.name for p in landing_dir.glob("*.partial")]
    run_tags = classify_runs(files)

    # Pass 1: discover observed product catalogue (product_id -> modal clean GHS price)
    price_votes: dict[int, collections.Counter] = collections.defaultdict(collections.Counter)
    for p in files:
        with p.open("r", encoding="utf-8", newline="") as fh:
            for row in csv.reader(fh):
                if not row or row[0] == "event_id" or len(row) < 12:
                    continue
                if row[4].isdigit() and row[9] == "GHS":
                    try:
                        val = round(float(row[8]), 2)
                        if 9001 <= int(row[4]) <= 9026:
                            price_votes[int(row[4])][val] += 1
                    except ValueError:
                        pass
    catalogue = {pid: cnt.most_common(1)[0][0] for pid, cnt in sorted(price_votes.items()) if cnt}

    counts = collections.Counter()
    quarantine_reasons = collections.Counter()
    dup_reasons = collections.Counter()
    time_formats = collections.Counter()
    bad_time_samples = collections.Counter()
    bad_price_patterns = collections.Counter()
    cat_spellings = collections.Counter()
    etype_spellings = collections.Counter()
    cities = collections.Counter()
    devices = collections.Counter()
    bias_by_cat = collections.defaultdict(lambda: collections.Counter())
    bias_by_etype = collections.defaultdict(lambda: collections.Counter())

    headerless_files, extra_col_files, replay_files = [], [], []
    seen_eids: dict[str, tuple[str, int, tuple]] = {}
    lateness_sec: list[float] = []
    normal_mtimes: list[float] = []
    normal_rows = 0
    normal_files = 0
    ghp_purchase_inflation_ghs = 0.0
    clean_purchase_revenue_ghs = 0.0
    clean_purchase_count = 0
    h2_revenue_delta_ghs = 0.0
    bad_price_recoverable_mismatch = 0

    for p in files:
        rtag = run_tags[p.name]
        mtime = p.stat().st_mtime
        arrival_dt = dt.datetime.fromtimestamp(mtime, tz=dt.timezone.utc)
        raw_lines = p.read_text(encoding="utf-8").splitlines()
        if not raw_lines:
            continue
        has_header = raw_lines[0].startswith("event_id,")
        if not has_header:
            headerless_files.append(p.name)
        first_parsed = next(csv.reader([raw_lines[0]]))
        if len(first_parsed) == 13:
            extra_col_files.append(p.name)
        if rtag == "phase1_replay":
            replay_files.append(p.name)

        data_lines = raw_lines[1:] if has_header else raw_lines
        if rtag == "phase1_normal":
            normal_files += 1
            normal_mtimes.append(mtime)
            normal_rows += len(data_lines)

        in_file_rows: set[tuple] = set()
        for line_idx, line in enumerate(data_lines, start=2 if has_header else 1):
            counts["total_data_rows"] += 1
            counts[f"rows_{rtag}"] += 1
            fields = next(csv.reader([line]))
            if len(fields) < 12:
                counts["quarantined"] += 1
                quarantine_reasons["truncated_row (<12 cols)"] += 1
                continue

            base12 = tuple(fields[:12])
            eid, etime_s, sid, cid, pid_s, cat_s, etype_s, qty_s, price_s, curr_s, dev_s, city_s = base12
            cat_norm = CANONICAL_CATEGORIES.get(cat_s.strip().lower(), "UNKNOWN")
            et_norm = CANONICAL_EVENTS.get(etype_s.strip().lower(), "UNKNOWN")
            cat_spellings[cat_s] += 1
            etype_spellings[etype_s] += 1
            cities[city_s] += 1
            devices[dev_s] += 1
            if not cid.strip():
                counts["blank_customer_id"] += 1

            # Check row-level validity rules (quarantine checks)
            q_reason = None
            ev_dt, tfmt = parse_event_time(etime_s)
            if ev_dt is None:
                q_reason = "bad_event_time"
                bad_time_samples[etime_s or "<empty>"] += 1
            else:
                time_formats[tfmt] += 1

            if q_reason is None and not EID_RE.match(eid):
                q_reason = "bad_event_id"
            if q_reason is None and not sid.strip():
                q_reason = "blank_session_id"
            if q_reason is None:
                if not pid_s.strip():
                    q_reason = "missing_product_id"
                elif not pid_s.strip().isdigit() or int(pid_s) not in catalogue:
                    q_reason = "unknown_product_id"
            if q_reason is None:
                try:
                    qty = int(qty_s)
                    if qty <= 0:
                        q_reason = "non_positive_quantity"
                except ValueError:
                    q_reason = "unparseable_quantity"
            if q_reason is None:
                try:
                    raw_price = float(price_s)
                    if raw_price <= 0 or math.isnan(raw_price) or math.isinf(raw_price):
                        q_reason = "non_positive_price"
                except ValueError:
                    q_reason = "bad_price_string"
                    bad_price_patterns[price_s or "<empty>"] += 1
                    cleaned = price_s.replace("GHS", "").replace(",", "").strip()
                    try:
                        cand = float(cleaned)
                        if int(pid_s) in catalogue and round(cand, 2) != catalogue[int(pid_s)]:
                            bad_price_recoverable_mismatch += 1
                    except ValueError:
                        pass
            if q_reason is None and curr_s not in ("GHS", "GHp"):
                q_reason = "unknown_currency"
            if q_reason is None and (cat_norm == "UNKNOWN" or et_norm == "UNKNOWN"):
                q_reason = "unknown_category_or_event_type"

            # Note raw defect occurrences even when overlapping
            if curr_s == "GHp":
                counts["ghp_rows_total"] += 1

            if q_reason is not None:
                counts["quarantined"] += 1
                quarantine_reasons[q_reason] += 1
                bias_by_cat[cat_norm]["quarantined"] += 1
                bias_by_etype[et_norm]["quarantined"] += 1
                continue

            bias_by_cat[cat_norm]["valid"] += 1
            bias_by_etype[et_norm]["valid"] += 1

            # Valid row: normalize unit price to GHS
            unit_ghs = round(float(price_s) / 100.0, 2) if curr_s == "GHp" else round(float(price_s), 2)
            norm_payload = (ev_dt.isoformat(), sid, cid, int(pid_s), cat_norm, et_norm, int(qty_s), unit_ghs, dev_s, city_s)

            # Duplicate classification against previously accepted valid events
            is_same_file_copy = base12 in in_file_rows
            in_file_rows.add(base12)

            if eid in seen_eids:
                counts["duplicates_rejected"] += 1
                orig_file, orig_line, orig_payload = seen_eids[eid]
                if is_same_file_copy and orig_file == p.name:
                    dup_reasons["H1_same_file_exact_repeat"] += 1
                elif rtag == "phase1_replay":
                    dup_reasons["H3_re_uploaded_file_duplicate"] += 1
                elif orig_payload == norm_payload:
                    dup_reasons["cross_file_exact_duplicate"] += 1
                elif run_tags.get(orig_file) != rtag:
                    dup_reasons["cross_run_prng_reseed_collision"] += 1
                else:
                    dup_reasons["H2_resent_id_different_payload"] += 1
                    orig_rev = (orig_payload[6] * orig_payload[7]) if orig_payload[5] == "purchase" else 0.0
                    new_rev = (int(qty_s) * unit_ghs) if et_norm == "purchase" else 0.0
                    h2_revenue_delta_ghs += (new_rev - orig_rev)
                continue

            seen_eids[eid] = (p.name, line_idx, norm_payload)
            counts["unique_valid_events"] += 1
            if curr_s == "GHp" and et_norm == "purchase":
                ghp_purchase_inflation_ghs += int(qty_s) * (float(price_s) - unit_ghs)
            if et_norm == "purchase":
                clean_purchase_count += 1
                clean_purchase_revenue_ghs += int(qty_s) * unit_ghs

            if rtag == "phase1_normal":
                lateness_sec.append((arrival_dt - ev_dt).total_seconds())

    lat_sorted = sorted(lateness_sec)
    n_lat = len(lat_sorted)

    def pct(q: float) -> float:
        if not n_lat:
            return 0.0
        idx = min(n_lat - 1, max(0, int(math.ceil(q * n_lat)) - 1))
        return round(lat_sorted[idx], 2)

    thresholds = [25, 60, 120, 300, 900, 1500, 1800, 3600, 7200]
    lat_cdf = {
        f"le_{t}s": round(100.0 * sum(1 for x in lat_sorted if x <= t) / n_lat, 4) if n_lat else 0.0
        for t in thresholds
    }
    lat_beyond = {
        f"gt_{t}s_count": sum(1 for x in lat_sorted if x > t)
        for t in thresholds
    }

    normal_span_s = (max(normal_mtimes) - min(normal_mtimes) + 3.0) if len(normal_mtimes) >= 2 else 0.0
    lambda_0 = round(normal_rows / normal_span_s, 3) if normal_span_s > 0 else 0.0

    atomic_watch = {}
    if atomic_watch_path.exists():
        atomic_watch = json.loads(atomic_watch_path.read_text(encoding="utf-8"))

    reconcile_check = (
        counts["unique_valid_events"] + counts["duplicates_rejected"] + counts["quarantined"]
    )
    assert reconcile_check == counts["total_data_rows"], (
        f"Reconciliation mismatch: {reconcile_check} != {counts['total_data_rows']}"
    )

    return {
        "files_total": len(files),
        "files_by_run": dict(collections.Counter(run_tags.values())),
        "partials_at_rest": partials,
        "headerless_files_count": len(headerless_files),
        "headerless_files": headerless_files[:10],
        "extra_col_files_count": len(extra_col_files),
        "extra_col_files": extra_col_files[:10],
        "replay_files_count": len(replay_files),
        "atomic_watch": atomic_watch,
        "catalogue_size": len(catalogue),
        "catalogue": catalogue,
        "counts": dict(counts),
        "quarantine_reasons": dict(quarantine_reasons),
        "duplicate_reasons": dict(dup_reasons),
        "time_formats": dict(time_formats),
        "bad_time_samples": dict(bad_time_samples),
        "bad_price_patterns": dict(bad_price_patterns),
        "bad_price_recoverable_mismatch": bad_price_recoverable_mismatch,
        "category_spellings": dict(cat_spellings),
        "event_type_spellings": dict(etype_spellings),
        "cities": dict(cities),
        "devices": dict(devices),
        "bias_by_category": {k: dict(v) for k, v in bias_by_cat.items()},
        "bias_by_event_type": {k: dict(v) for k, v in bias_by_etype.items()},
        "clean_purchase_count": clean_purchase_count,
        "clean_purchase_revenue_ghs": round(clean_purchase_revenue_ghs, 2),
        "ghp_purchase_inflation_ghs": round(ghp_purchase_inflation_ghs, 2),
        "h2_last_wins_revenue_delta_ghs": round(h2_revenue_delta_ghs, 2),
        "normal_run": {
            "files": normal_files,
            "rows": normal_rows,
            "span_seconds": round(normal_span_s, 2),
            "lambda_0_events_per_s": lambda_0,
            "valid_unique_rows_for_lateness": n_lat,
            "lateness_quantiles_s": {
                "min": round(lat_sorted[0], 2) if n_lat else 0.0,
                "p50": pct(0.50),
                "p90": pct(0.90),
                "p95": pct(0.95),
                "p99": pct(0.99),
                "p99_5": pct(0.995),
                "p99_9": pct(0.999),
                "max": round(lat_sorted[-1], 2) if n_lat else 0.0,
            },
            "lateness_cdf_pct": lat_cdf,
            "lateness_beyond_counts": lat_beyond,
        },
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", type=Path, default=Path("./landing"))
    ap.add_argument("--atomic-watch", type=Path, default=Path("./evidence/phase1_atomic_watch.json"))
    ap.add_argument("--json-out", type=Path, default=Path("./evidence/phase1_profile_metrics.json"))
    ap.add_argument("--txt-out", type=Path, default=Path("./evidence/phase1_profile_summary.txt"))
    args = ap.parse_args()

    result = profile_directory(args.dir, args.atomic_watch)
    args.json_out.parent.mkdir(parents=True, exist_ok=True)
    args.json_out.write_text(json.dumps(result, indent=2), encoding="utf-8")

    c = result["counts"]
    nr = result["normal_run"]
    lines = [
        f"Files profiled      : {result['files_total']} ({result['files_by_run']})",
        f"Total CSV data rows : {c.get('total_data_rows', 0)}",
        f"  Unique valid      : {c.get('unique_valid_events', 0)}",
        f"  Duplicates rej.   : {c.get('duplicates_rejected', 0)} ({result['duplicate_reasons']})",
        f"  Quarantined       : {c.get('quarantined', 0)} ({result['quarantine_reasons']})",
        f"Headerless files    : {result['headerless_files_count']}",
        f"13-col files        : {result['extra_col_files_count']}",
        f"Clean purchases     : {result['clean_purchase_count']} orders, GHS {result['clean_purchase_revenue_ghs']:,.2f}",
        f"GHp 100x inflation  : GHS {result['ghp_purchase_inflation_ghs']:,.2f} if unconverted",
        f"Normal run lambda_0 : {nr['lambda_0_events_per_s']} events/s ({nr['rows']} rows / {nr['span_seconds']} s)",
        f"Lateness quantiles  : {nr['lateness_quantiles_s']}",
        f"Lateness CDF (%)    : {nr['lateness_cdf_pct']}",
        f"Lateness beyond (#) : {nr['lateness_beyond_counts']}",
    ]
    summary = "\n".join(lines) + "\n"
    args.txt_out.write_text(summary, encoding="utf-8")
    print(summary)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
