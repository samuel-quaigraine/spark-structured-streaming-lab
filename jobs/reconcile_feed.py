#!/usr/bin/env python3
"""Three-proof reconciliation verifier for Kloud Kart streaming tables (`reconcile-feed`).

Purpose:
  Executes the three mathematical proofs required by `context/correctness_model.md` §3:
    1. Feed -> Tables left anti join (every CSV data row accounted for 1-to-1)
    2. Scoreboard ≡ Raw symmetric difference (`EXCEPT ALL` both directions = 0 rows)
    3. Finance UTC daily purchase orders, units, and GHS revenue (including late rows)
"""
from __future__ import annotations

import argparse
import datetime as dt
import html
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from config import Settings, connect_db, get_logger, load_settings, new_run_id
from feed_schema import is_header_fields, parse_csv_line
from sql_queries import FINANCE_DAILY_SQL, SCOREBOARD_INVARIANT_SQL


def _collect_landed_data_rows(settings: Settings) -> list[tuple[str, int]]:
    seen_files: dict[str, Path] = {}
    for folder in (settings.landing_dir, settings.archive_dir):
        if folder.exists():
            for p in folder.rglob("events_*.csv"):
                seen_files.setdefault(p.name, p)

    file_rows: list[tuple[str, int]] = []
    for fname, path in sorted(seen_files.items()):
        lines = path.read_text(encoding="utf-8").splitlines()
        data_idx = 0
        for raw_idx, line in enumerate(lines):
            if raw_idx == 0 and is_header_fields(parse_csv_line(line)):
                continue
            data_idx += 1
            file_rows.append((fname, data_idx))
    return file_rows


def _check_file_antijoin(cur, file_rows: list[tuple[str, int]]) -> tuple[int, int, list]:
    cur.execute("CREATE TEMP TABLE landed_manifest (source_file TEXT, source_row_num INTEGER) ON COMMIT DROP")
    with cur.copy("COPY landed_manifest (source_file, source_row_num) FROM STDIN") as cp:
        for f_row in file_rows:
            cp.write_row(f_row)

    union_cte = (
        "WITH db_union AS ("
        "SELECT source_file, source_row_num FROM events UNION ALL "
        "SELECT source_file, source_row_num FROM duplicate_events UNION ALL "
        "SELECT source_file, source_row_num FROM quarantine) "
    )
    cur.execute(
        union_cte + "SELECT m.source_file, m.source_row_num FROM landed_manifest m "
        "LEFT JOIN db_union u ON u.source_file = m.source_file AND u.source_row_num = m.source_row_num "
        "WHERE u.source_file IS NULL ORDER BY m.source_file, m.source_row_num"
    )
    missing_list = cur.fetchall()
    cur.execute(
        union_cte + "SELECT COUNT(*) FROM db_union u "
        "LEFT JOIN landed_manifest m ON m.source_file = u.source_file AND m.source_row_num = u.source_row_num "
        "WHERE m.source_file IS NULL"
    )
    return len(missing_list), cur.fetchone()[0], missing_list[:10]


def _query_db_proofs(cur, run_id: str, file_rows: list[tuple[str, int]], check_files: bool) -> dict:
    cur.execute("INSERT INTO pipeline_runs (run_id, step, status) VALUES (%s, 'reconcile_feed', 'running')", (run_id,))
    cur.execute("SELECT COUNT(*) FROM events")
    events_cnt = cur.fetchone()[0]
    cur.execute("SELECT reason, COUNT(*) FROM duplicate_events GROUP BY reason ORDER BY reason")
    dup_by_reason = dict(cur.fetchall())
    cur.execute("SELECT reason, COUNT(*) FROM quarantine GROUP BY reason ORDER BY reason")
    qua_by_reason = dict(cur.fetchall())

    missing_in_db, extra_in_db, missing_samples = (
        _check_file_antijoin(cur, file_rows) if check_files else (0, 0, [])
    )
    cur.execute(SCOREBOARD_INVARIANT_SQL)
    sb_diffs = cur.fetchall()
    cur.execute(FINANCE_DAILY_SQL)
    finance_days = [
        {"utc_day": r[0], "purchase_orders": r[1], "units_sold": r[2], "purchase_revenue_ghs": r[3], "late_purchases_included": r[4]}
        for r in cur.fetchall()
    ]
    cur.execute("SELECT COUNT(*), COALESCE(SUM(event_count), 0), COALESCE(SUM(revenue_ghs), 0)::text FROM scoreboard")
    sb_summary = cur.fetchone()
    return {
        "events_cnt": events_cnt, "dup_by_reason": dup_by_reason, "qua_by_reason": qua_by_reason,
        "missing_in_db": missing_in_db, "extra_in_db": extra_in_db, "missing_samples": missing_samples,
        "sb_diffs": sb_diffs, "finance_days": finance_days, "sb_summary": sb_summary,
    }


def run_reconciliation(settings: Settings, check_files: bool = True) -> dict:
    run_id = new_run_id("reconcile")
    logger = get_logger("reconcile_feed", settings.log_file)
    file_rows = _collect_landed_data_rows(settings) if check_files else []

    with connect_db(settings) as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                d = _query_db_proofs(cur, run_id, file_rows, check_files)
                dup_cnt = sum(d["dup_by_reason"].values())
                qua_cnt = sum(d["qua_by_reason"].values())
                proof1_ok = (not check_files) or (d["missing_in_db"] == 0 and d["extra_in_db"] == 0 and len(file_rows) == (d["events_cnt"] + dup_cnt + qua_cnt))
                proof2_ok = len(d["sb_diffs"]) == 0
                all_ok = proof1_ok and proof2_ok
                cur.execute(
                    "UPDATE pipeline_runs SET finished_at = clock_timestamp(), rows_affected = %s, status = %s, error_detail = %s "
                    "WHERE run_id = %s AND step = 'reconcile_feed'",
                    (d["events_cnt"] + dup_cnt + qua_cnt, "ok" if all_ok else "failed", None if all_ok else f"p1={proof1_ok} p2={proof2_ok}", run_id),
                )

    verdict = f"Raw: {'yes' if proof1_ok else 'no'}. Scoreboard: {'yes' if proof2_ok else 'no'}. Reason: anti-join missing={d['missing_in_db']}, extra={d['extra_in_db']}, scoreboard_symmetric_diff={len(d['sb_diffs'])}."
    logger.info("step=reconcile_feed status=%s run_id=%s verdict=\"%s\"", "ok" if all_ok else "failed", run_id, verdict)
    return {
        "run_id": run_id, "timestamp_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "all_proofs_passed": all_ok, "verdict": verdict,
        "proof1_feed_to_tables": {
            "passed": proof1_ok, "landed_file_rows": len(file_rows) if check_files else None,
            "events_inserted": d["events_cnt"], "duplicates_rejected": dup_cnt, "duplicates_by_reason": d["dup_by_reason"],
            "quarantined": qua_cnt, "quarantined_by_reason": d["qua_by_reason"], "sum_table_outcomes": d["events_cnt"] + dup_cnt + qua_cnt,
            "anti_join_missing_in_db": d["missing_in_db"], "anti_join_extra_in_db": d["extra_in_db"], "missing_samples": d["missing_samples"],
        },
        "proof2_scoreboard_invariant": {
            "passed": proof2_ok, "scoreboard_buckets": d["sb_summary"][0], "scoreboard_total_events": d["sb_summary"][1],
            "scoreboard_total_revenue_ghs": d["sb_summary"][2], "symmetric_diff_count": len(d["sb_diffs"]), "diff_samples": d["sb_diffs"][:10],
        },
        "proof3_finance_utc_purchases": d["finance_days"],
    }


def _render_html(res: dict) -> str:
    p1, p2 = res["proof1_feed_to_tables"], res["proof2_scoreboard_invariant"]
    fin = "".join(
        f"<tr><td>{html.escape(d['utc_day'])}</td><td class='num'>{d['purchase_orders']:,}</td>"
        f"<td class='num'>{d['units_sold']:,}</td><td class='num'>GHS {d['purchase_revenue_ghs']}</td>"
        f"<td class='num'>{d['late_purchases_included']:,}</td></tr>"
        for d in res["proof3_finance_utc_purchases"]
    )
    col = "#5fe3a1" if res["all_proofs_passed"] else "#ff8a73"
    return (
        f"<!DOCTYPE html><html lang='en'><head><meta charset='utf-8'><title>Reconciliation</title>"
        f"<style>"
        f"body{{background:#0f0a1e;color:#ece7f8;font-family:system-ui,sans-serif;padding:40px;max-width:1080px;margin:auto}}\n"
        f"h2{{color:#c9b8ff;margin-top:28px}}\n"
        f".v{{margin-top:14px;padding:14px 18px;border-left:5px solid {col};background:#1a1230;font-family:monospace}}\n"
        f"table{{width:100%;border-collapse:collapse;margin-top:10px;background:#1a1230}}\n"
        f"th,td{{padding:10px 14px;border-bottom:1px solid rgba(236,231,248,.14);text-align:left}}\n"
        f".num{{text-align:right;font-family:monospace}}"
        f"</style></head><body>"
        f"<h1>Kloud Kart Feed ↔ Raw ↔ Scoreboard Reconciliation</h1><div class='v'>{html.escape(res['verdict'])}</div>"
        f"<h2>Proof 1: Feed → Tables Left Anti Join</h2><table><tr><th>Stage</th><th class='num'>Rows</th><th>Detail</th></tr>"
        f"<tr><td>Landed CSV rows</td><td class='num'>{p1['landed_file_rows']}</td><td>Counted directly from disk</td></tr>"
        f"<tr><td>Inserted (<code>events</code>)</td><td class='num'>{p1['events_inserted']:,}</td><td>Unique valid events</td></tr>"
        f"<tr><td>Duplicates (<code>duplicate_events</code>)</td><td class='num'>{p1['duplicates_rejected']:,}</td><td>{html.escape(str(p1['duplicates_by_reason']))}</td></tr>"
        f"<tr><td>Quarantined (<code>quarantine</code>)</td><td class='num'>{p1['quarantined']:,}</td><td>{html.escape(str(p1['quarantined_by_reason']))}</td></tr>"
        f"<tr><td>Unexplained (Anti-Join)</td><td class='num'>{p1['anti_join_missing_in_db']}</td><td>Extra in DB: {p1['anti_join_extra_in_db']}</td></tr></table>"
        f"<h2>Proof 2: Scoreboard ≡ Raw</h2><p>Buckets: <code>{p2['scoreboard_buckets']:,}</code> • Total events: <code>{p2['scoreboard_total_events']:,}</code> • Revenue: <code>GHS {p2['scoreboard_total_revenue_ghs']}</code> • Symmetric diff: <code>{p2['symmetric_diff_count']}</code></p>"
        f"<h2>Proof 3: Finance Daily Purchases (UTC)</h2><table><tr><th>UTC Day</th><th class='num'>Orders</th><th class='num'>Units</th><th class='num'>Revenue</th><th class='num'>Late (&gt;θ)</th></tr>{fin}</table></body></html>"
    )


def main() -> int:
    ap = argparse.ArgumentParser(description="Run the 3 Kloud Kart reconciliation proofs.")
    ap.add_argument("--skip-files", action="store_true")
    ap.add_argument("--json-out", type=Path, default=Path("./evidence/reconcile_latest.json"))
    ap.add_argument("--html-out", type=Path, default=Path("./reports/reconcile_report.html"))
    args = ap.parse_args()

    res = run_reconciliation(load_settings(), check_files=not args.skip_files)
    args.json_out.parent.mkdir(parents=True, exist_ok=True)
    args.json_out.write_text(json.dumps(res, indent=2, default=str), encoding="utf-8")
    args.html_out.parent.mkdir(parents=True, exist_ok=True)
    args.html_out.write_text(_render_html(res), encoding="utf-8")
    sys.stdout.write(json.dumps(res, indent=2, default=str) + "\n")
    return 0 if res["all_proofs_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
