#!/usr/bin/env python3
"""Live category cart-to-purchase drop detector (`improvement.md` working artefact, Phase 6).

Purpose:
  Solves the exact operational blind spot Nana Adjei raised in the brief: during last
  month's phone-accessories flash sale, shoppers added items to cart without checking out
  because the discount wasn't deep enough, and nobody saw it until next morning's report.
  Compares each category's recent N-minute cart-to-purchase ratio against its baseline
  funnel conversion and surfaces categories stalling above a minimum cart-add volume,
  estimating unpurchased cart GHS at risk.
Inputs:
  PostgreSQL `scoreboard` and `events` tables (or an injected row set for deterministic tests).
Outputs:
  Structured JSON report (`--out`), human-readable console summary, and optional Mailpit alert.
Edge cases handled:
  Zero cart adds (`NULLIF`/safe division), sparse traffic below `--min-carts` threshold,
  empty tables, and deterministic `--as-of-utc` window evaluation for reproducible demos.
"""
from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from config import Settings, connect_db, load_settings
from freshness_check import send_alert_email


@dataclasses.dataclass(frozen=True)
class CategoryFunnelRow:
    category: str
    recent_views: int
    recent_carts: int
    recent_purchases: int
    baseline_carts: int
    baseline_purchases: int
    avg_order_value_ghs: float


def evaluate_cart_conversion(
    rows: list[CategoryFunnelRow],
    min_carts: int = 15,
    drop_ratio_threshold: float = 0.65,
    fallback_baseline_rate: float = 0.42,
) -> list[dict]:
    """Pure evaluation function: flag categories whose checkout rate fell below threshold * baseline."""
    results: list[dict] = []
    for r in sorted(rows, key=lambda x: x.category):
        live_rate = (r.recent_purchases / r.recent_carts) if r.recent_carts > 0 else None
        base_rate = (
            (r.baseline_purchases / r.baseline_carts)
            if r.baseline_carts >= min_carts
            else fallback_baseline_rate
        )
        ratio_vs_base = (live_rate / base_rate) if (live_rate is not None and base_rate > 0) else None
        flagged = (
            r.recent_carts >= min_carts
            and ratio_vs_base is not None
            and ratio_vs_base < drop_ratio_threshold
        )
        expected_orders = r.recent_carts * base_rate
        missed_orders = max(0.0, expected_orders - r.recent_purchases) if flagged else 0.0
        revenue_at_risk_ghs = round(missed_orders * r.avg_order_value_ghs, 2)
        results.append({
            "category": r.category,
            "recent_views": r.recent_views,
            "recent_carts": r.recent_carts,
            "recent_purchases": r.recent_purchases,
            "live_cart_to_purchase_rate": round(live_rate, 4) if live_rate is not None else None,
            "baseline_cart_to_purchase_rate": round(base_rate, 4),
            "ratio_vs_baseline": round(ratio_vs_base, 4) if ratio_vs_base is not None else None,
            "cart_abandonment_alert": flagged,
            "estimated_missed_orders_in_window": round(missed_orders, 1),
            "estimated_revenue_at_risk_ghs": revenue_at_risk_ghs,
        })
    return results


FUNNEL_WINDOW_SQL = """
WITH anchor AS (
    SELECT COALESCE(%s::timestamptz, MAX(window_minute)) AS ref_ts
    FROM scoreboard
),
recent AS (
    SELECT
        s.category,
        SUM(CASE WHEN s.event_type = 'view' THEN s.event_count ELSE 0 END)::int AS views,
        SUM(CASE WHEN s.event_type = 'add_to_cart' THEN s.event_count ELSE 0 END)::int AS carts,
        SUM(CASE WHEN s.event_type = 'purchase' THEN s.event_count ELSE 0 END)::int AS purchases
    FROM scoreboard s
    CROSS JOIN anchor a
    WHERE a.ref_ts IS NOT NULL
      AND s.window_minute > a.ref_ts - make_interval(mins => %s)
      AND s.window_minute <= a.ref_ts
    GROUP BY s.category
),
prior AS (
    SELECT
        s.category,
        SUM(CASE WHEN s.event_type = 'add_to_cart' THEN s.event_count ELSE 0 END)::int AS base_carts,
        SUM(CASE WHEN s.event_type = 'purchase' THEN s.event_count ELSE 0 END)::int AS base_purchases
    FROM scoreboard s
    CROSS JOIN anchor a
    WHERE a.ref_ts IS NOT NULL
      AND s.window_minute <= a.ref_ts - make_interval(mins => %s)
    GROUP BY s.category
),
aov AS (
    SELECT
        category,
        COALESCE(AVG(quantity * unit_price_ghs), 0)::float8 AS avg_order_ghs
    FROM events
    WHERE event_type = 'purchase'
    GROUP BY category
)
SELECT
    r.category,
    r.views,
    r.carts,
    r.purchases,
    COALESCE(p.base_carts, 0) AS base_carts,
    COALESCE(p.base_purchases, 0) AS base_purchases,
    COALESCE(v.avg_order_ghs, 0.0) AS avg_order_ghs
FROM recent r
LEFT JOIN prior p ON p.category = r.category
LEFT JOIN aov v ON v.category = r.category
ORDER BY r.category;
"""


def fetch_funnel_rows(settings: Settings, window_minutes: int, as_of_utc: str | None) -> list[CategoryFunnelRow]:
    with connect_db(settings) as conn:
        with conn.cursor() as cur:
            cur.execute(FUNNEL_WINDOW_SQL, (as_of_utc, window_minutes, window_minutes))
            return [CategoryFunnelRow(*row) for row in cur.fetchall()]


def main() -> int:
    ap = argparse.ArgumentParser(description="Check live category cart-to-purchase conversion drops.")
    ap.add_argument("--window-minutes", type=int, default=15)
    ap.add_argument("--min-carts", type=int, default=15)
    ap.add_argument("--drop-ratio", type=float, default=0.65, help="Alert when live_rate < drop_ratio * baseline")
    ap.add_argument("--as-of-utc", default=None, help="Optional ISO timestamp anchor (defaults to latest scoreboard minute)")
    ap.add_argument("--send-email", action="store_true", help="Send Mailpit alert if any category is flagged")
    ap.add_argument("--out", type=Path, default=Path("./evidence/cart_conversion_check.json"))
    args = ap.parse_args()

    settings = load_settings()
    rows = fetch_funnel_rows(settings, args.window_minutes, args.as_of_utc)
    evaluated = evaluate_cart_conversion(rows, min_carts=args.min_carts, drop_ratio_threshold=args.drop_ratio)
    alerts = [e for e in evaluated if e["cart_abandonment_alert"]]

    payload = {
        "evaluated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "window_minutes": args.window_minutes,
        "min_carts": args.min_carts,
        "drop_ratio_threshold": args.drop_ratio,
        "alerts_triggered": len(alerts),
        "categories": evaluated,
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    if alerts and args.send_email:
        lines = [
            f"Promotion Cart-Abandonment Signal ({args.window_minutes}-min window):",
            "",
        ]
        for a in alerts:
            lines.append(
                f"- {a['category']}: {a['recent_carts']} cart adds -> only {a['recent_purchases']} purchases "
                f"({100*(a['live_cart_to_purchase_rate'] or 0):.1f}% vs {100*a['baseline_cart_to_purchase_rate']:.1f}% baseline; "
                f"~GHS {a['estimated_revenue_at_risk_ghs']:,.2f} at risk)."
            )
        send_alert_email(
            settings,
            subject=f"[PROMO SIGNAL] Cart-to-Purchase Drop in {', '.join(a['category'] for a in alerts)}",
            body="\n".join(lines),
        )

    sys.stdout.write(json.dumps(payload, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
