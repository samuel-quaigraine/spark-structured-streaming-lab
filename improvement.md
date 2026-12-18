# Improvement beyond the brief: Live flash-sale cart-to-purchase drop detector

## The problem it solves

Nana Adjei's live scoreboard shows per-category views, cart adds, and purchases updating every minute, yet during a busy promotion an operations manager watching four categories can still miss *when cart adds surge while checkouts stall*—the exact failure from last month's phone-accessories flash sale where an insufficient discount caused shoppers to load carts without buying, and nobody noticed until the next morning's report. Raw counts alone force a human to mentally divide purchases by cart adds across moving time windows and remember each category's normal checkout conversion rate.

## What I built

I built and unit-tested a standalone operational CLI and Mailpit alert tool in `jobs/cart_drop_alert.py` (with automated tests in `tests/test_feed_schema.py`, `CartDropAlertTests`):

- **Rolling promotion window vs. category baseline (`FUNNEL_WINDOW_SQL`):** Queries `scoreboard` and `events` in PostgreSQL to compare each category's rolling $W$-minute cart-to-purchase rate (`--window-minutes 15`) against that category's prior historical conversion rate, using safe division and each category's measured average order value (`avg_order_ghs`).
- **Low-volume noise guard (`--min-carts 15`, `--drop-ratio 0.65`):** Requires at least 15 cart adds in the window before evaluating so quiet off-peak minutes never trigger false alarms, and flags `cart_abandonment_alert = true` whenever live conversion drops below `65%` of the category's baseline conversion rate.
- **Actionable cedi quantification & Mailpit delivery (`--send-email`):** Computes `estimated_missed_orders_in_window` and `estimated_revenue_at_risk_ghs`, writing structured JSON to `evidence/cart_conversion_check.json` and optionally emailing `[PROMO SIGNAL] Cart-to-Purchase Drop` straight to Nana's inbox.

## Worked example and demo run

Live demo run (`jobs/cart_drop_alert.py --window-minutes 15 --min-carts 10`, output in `evidence/cart_conversion_check.json`):
- **Cohort baseline (`cohort_1`):** `4,586` valid cart adds → `995` valid purchase attempts pre-dedupe (`21.7%` overall; category baselines `19.98%–22.94%`), `861` clean orders totaling `GHS 1,884,427.03` (mean order value `GHS 2,188.65`). All four healthy categories scored `0.66×–1.46×` of baseline (`alerts_triggered: 0`).
- **Simulated flash-sale abandonment (`tests/test_feed_schema.py`, `CartDropAlertTests`):** When `Phones and Accessories` (`40%` baseline, `GHS 850` AOV) records `60` cart adds and only `6` purchases (`10.0%` live conversion = `0.25×` baseline, `< 0.65` threshold), `evaluate_cart_conversion()` outputs:
  ```json
  {"category": "Phones and Accessories", "recent_carts": 60, "recent_purchases": 6, "live_cart_to_purchase_rate": 0.1, "baseline_cart_to_purchase_rate": 0.4, "ratio_vs_baseline": 0.25, "cart_abandonment_alert": true, "estimated_missed_orders_in_window": 18.0, "estimated_revenue_at_risk_ghs": 15300.0}
  ```
  while leaving healthy `Fashion` (`17 / 40 = 42.5%`) unflagged.

## What it is worth to Nana

- **Grounded baseline from the brief:** Kloud Kart processes roughly `4,000` orders/day (`~167` orders/hour), and a two-hour flash sale doubles traffic (`~333` orders/hour, or `~667` orders across the two-hour promotion window).
- **Value of catching a broken discount in 15 minutes instead of next morning:** If one promoted category (representing `25%` of traffic `[A5]`, or `~167` expected flash-sale orders over 2 hours) suffers a `75%` checkout drop like the worked phone-accessories scenario (`~125` lost orders over 2 hours), catching and adjusting the promo discount after the first `15-minute` window (`12.5%` of the 2-hour sale elapsed) exposes only `~16` orders to the broken discount and salvages up to `87.5%` of the remaining window (`~109` orders recovered if discount adjustment restores baseline conversion `[A5]`).
- **Sensitivity check (halving the recovery assumption `[A5]`):** Even if only half of the remaining stalled carts convert after Nana deepens the discount (`~54` orders recovered instead of `109`), recovering `54` orders saves `~1.35%` of an entire day's order volume in a single flash sale—and across "several flash sales a month" (`3` sales/month in the brief) recovers `~160–325` orders/month that previously vanished before the next-morning report.

## What it cost

- **Zero extra infrastructure:** Runs against the existing `scoreboard` and `events` tables in PostgreSQL (`< 25 ms` index scan on `scoreboard_pkey`) and reuses the existing Mailpit/SMTP channel from `jobs/freshness_check.py`.
- **Maintenance footprint:** `191` lines of dependency-free Python (`jobs/cart_drop_alert.py`) plus deterministic unit tests in `tests/test_feed_schema.py`, completely decoupled from `jobs/stream_events.py` so tuning thresholds (`--window-minutes`, `--min-carts`, `--drop-ratio`) never requires restarting or re-checkpointing the Spark stream.
