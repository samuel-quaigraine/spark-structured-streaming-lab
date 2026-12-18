# ADR-003: Set late-data threshold theta to 25 minutes, retain all valid late rows, and normalize/quarantine by strict contract

- **Status:** Accepted
- **Date:** 2026-12-18
- **Decision owner:** Data Engineering

## Context

Profiling `690` landed `cohort_1` CSV files (`54,774` rows in `data_findings.md`) revealed two intertwined correctness challenges:

1. **Bimodal late data ($\ell = \text{landed\_at} - \text{event\_time}$):** Across `25,920` valid normal-run events, `96.231%` arrived within `60 s` (`p50 = 13.68 s`, `p95 = 25.90 s`), `99.591%` arrived within **`25 min` (`1,500 s`, `106` rows beyond)**, `0` additional rows arrived between `25 min` and `2 h` ($F(25\text{ min}) = F(2\text{ h}) = 99.591\%$), and `106` rows (`0.409%`) arrived `2–30 hours` late—including `GHS 2,458.68` on `2026-12-17`.
2. **Mixed units, headerless files, and corrupted strings:** `416` pre-replay rows (`1.14%`) arrived in pesewas (`GHp`, $\times 100$); `15` files omitted headers (`H4`); `10` files added `ab_variant` (`H6`); `328` post-replay rows had non-numeric prices (`"GHS 240.00"`, `"1,240.00"`, `"null"`, `"N/A"`, blank)—where **`103/103`** `"GHS 240.00"`/`"1,240.00"` literals disagreed with the SKU's actual price; and `1,204` rows violated quantity, SKU (`9001–9026`), session, timestamp, or column-count rules.

## Decision

1. **Late-data threshold $\theta = 1,500\text{ s}$ (`25 minutes`):** Chosen at the empirical CDF knee (`99.591%`). All parseable late events are **retained** in `events` and applied to their true UTC `window_minute` in `scoreboard`, flagged with `is_late_beyond_theta = TRUE` (`106` normal-run rows) so Finance daily totals remain exact.
2. **Strict schema & quarantine contract (`jobs/feed_schema.py`):** Divide `GHp` prices by `100` into `unit_price_ghs`, read CSVs with explicit 14-column schema and `header=false` (filtering headers per row), allow `NULL` guest `customer_id`, map all 4 time formats / 11 event spellings / 9 category spellings, and route all contract violations (`1,532` rows post-replay) to `quarantine` with explicit reasons—never guessing or stripping `"GHS 240.00"`/`"1,240.00"` placeholders.

## Alternatives considered

### Alternative A: Spark `withWatermark("event_time", "25 minutes")` dropping post-$\theta$ rows

- **How it would work:** Aggregate windows in Spark state and discard events older than 25 minutes.
- **Why it is attractive:** Bounds Spark state automatically and freezes historical minutes.
- **Why rejected:** Silently drops the `106` multi-hour late events (`0.409%`), losing `GHS 2,458.68` on `2026-12-17` and breaking `scoreboard ≡ GROUP BY events`. Extending the watermark to `2 h` captures `0` extra rows while holding 4.8× larger state.

### Alternative B: Strip `"GHS "`/`","` on `"GHS 240.00"`/`"1,240.00"`, impute catalogue prices, or use Spark `header=true` + `DROPMALFORMED`

- **How it would work:** Clean currency symbols, look up SKU list prices on bad rows, and let Spark skip headers/bad lines.
- **Why it is attractive:** Zero custom validation code and fewer quarantined rows.
- **Why rejected:** `103/103` formatted price strings are fake placeholder constants, imputing list price during a flash sale misstates discounted revenue, `header=true` drops line 1 of all `15` headerless files, and `DROPMALFORMED` hides `1,532` bad rows without reasons.

## Consequences

- **What this buys:** Exact Finance parity (`0` unexplained rows across `54,774` landed rows), elimination of `+GHS 3,229,028.55` pesewa inflation, preservation of `15` headerless first events and `15,359` guest events, and uniform quarantine rates (`2.35%–2.91%` across categories, zero bias).
- **What this costs:** Scoreboard minutes `< 25 min` old see minor `~3.36%` medium-late revisions until settlement, and `27` pre-replay malformed purchase rows (`~GHS 59.1k` at mean order value) sit in `quarantine` for upstream fix.
- **What it costs the client if I am wrong:** If analysts treat `t + 25 min` exports as immutable and never re-query, they miss `0.409%` (`~16` orders/day at `4,000` orders/day); if legitimate prices begin using thousands commas, strict regex quarantines orders `>= GHS 1,000` until relaxed by contract.
- **What would make me revisit this:** Addition of new SKUs beyond `9001–9026` (sync `VALID_PRODUCT_IDS` from a product master table) or offline mobile queuing shifting the CDF knee past 25 minutes.

## What this survives

- Mixed `GHS`/`GHp` rows, headerless/13-column CSVs, quoted commas (`"Accra, Greater Accra"`), and out-of-order late arrivals up to 30 hours old without crashing or distorting Finance totals.
