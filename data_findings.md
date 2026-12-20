# Data findings — Kloud Kart

## Summary

We profiled `690` landed CSV micro-batches (`54,774` data rows) generated under `cohort_1` on pinned `2 CPU / 4 GiB` container hardware (`Lab 05A` stopped): `60` Phase 0 smoke files (`4,718` rows), `400` files from a 20-minute normal run (`31,657` rows over `1,202.59 s`, measured baseline rate **$\lambda_0 = 26.324\text{ events/s}$** $\approx 2.27\text{ M events/day}$), and `230` re-uploaded afternoon files from `--replay` (`18,399` rows). Every hypothesis in `context/data_hypotheses.md` (`H1`–`H14` plus all eight decoys) was detected and counted directly in landed files, and an additional defect—cross-invocation PRNG seed reuse colliding `event_id`s across separate generator starts—was uncovered.

Left uncleaned, two defects alone would destroy Nana Adjei's flash-sale trial: pesewa (`GHp`) prices not divided by `100` inflate purchase revenue by **+GHS 3,229,028.55** (+171.4% above true revenue of **GHS 1,884,427.03** across `861` clean orders), while whole-file re-uploads, intra-file repeats, and resent IDs inject **`22,790` duplicate valid rows** (`41.61%` of landed volume after replay). Our pipeline normalizes units and spellings, isolates **`1,532` malformed rows** (`2.80%`) into `quarantine` with explicit reasons (uniform `2.35%–2.91%` across categories and `2.47%–2.64%` across funnel steps, introducing zero category conversion bias), and proves **0 unexplained rows** and **0 double-counted cedis** across `--replay` (`evidence/reconcile_before_replay.json`, `evidence/reconcile_after_replay.json`, `reports/profile_report.html`).

## Reconciliation

Every landed CSV line was counted directly from disk (excluding `675` header lines across `675` headered files and preserving line 1 across `15` headerless files) and anti-joined `(source_file, source_row_num)` against PostgreSQL (`events ∪ duplicate_events ∪ quarantine`), closing with **0 missing and 0 extra rows**:

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Raw CSV lines across `690` landed files (`60` smoke + `400` 20-min normal + `230` replay) | `55,449` | — | Physical newline records read from `./landing/events_*.csv` |
| Header lines stripped (`event_id,event_time,...`) | `54,774` | `-675` | `675` files carried a header; `15` headerless files (`H4`, `2.17%`) had line 1 preserved as data |
| Quarantined: `bad_price_string` (`H10`) | `54,446` | `-328` | Non-numeric literals (`GHS 240.00`, `1,240.00`, `null`, `N/A`, blank); 100% mismatch product catalogue prices |
| Quarantined: `non_positive_quantity` (`H11`) | `54,140` | `-306` | `quantity` in `{0, -1, -2}` |
| Quarantined: `blank_session_id` (`H13`) | `53,914` | `-226` | Empty `session_id` breaks session funnel attribution |
| Quarantined: `missing_product_id` (`H12a`) | `53,695` | `-219` | Empty `product_id` |
| Quarantined: `unknown_product_id` (`H12b`) | `53,530` | `-165` | `product_id` in `50000–59999`, outside Kloud Kart's 26-SKU catalogue (`9001–9026`) |
| Quarantined: `bad_event_time` (`H14`) | `53,379` | `-151` | Empty, `0000-00-00 00:00:00`, `not_a_date`, or `2026-13-45 99:99:99` |
| Quarantined: `truncated_row` (`H7`) | `53,242` | `-137` | Fewer than 12 CSV fields (`4–11` columns) |
| Duplicate rejected: `cross_file_replay` (`H3`) | `35,522` | `-17,720` | Exact valid rows re-sent in `230` `--replay` files (note: `183` intra-file/resent rows inside replayed files classify under the two buckets below; total replay valid duplicates = `17,903`) |
| Duplicate rejected: `resent_id_different_payload` (`H2` + PRNG reseed) | `30,808` | `-4,714` | Existing `event_id` re-sent with altered fields (`67` intra-run `H2` conflicts + `4,595` cross-run PRNG-reseed shifted-time collisions + `52` inside replay) |
| Duplicate rejected: `same_file_repeat` (`H1`) | `30,452` | `-356` | Exact duplicate rows repeated inside the same file (`225` pre-replay + `131` inside replayed files) |
| **Accepted unique valid events (`events` & `scoreboard`)** | **`30,452`** | **`0` unexplained** | **`861` clean purchase orders = `GHS 1,884,427.03` (`events` MD5 & `scoreboard` MD5 identical before and after `--replay`)** |

### Exclusion & Quarantine Bias Check

To verify that isolating `1,036` pre-replay malformed rows (`1,532` post-replay) does not distort Nana's category conversion decisions, we measured quarantine rates across every canonical category and funnel step (`evidence/phase1_profile_before_replay.json`, excluding the `89` pre-replay truncated rows cut off before column 12):

- **By category (pre-replay):** `Phones and Accessories` `284 / 11,184` (`2.54%`), `Groceries` `198 / 8,434` (`2.35%`), `Appliances` `245 / 8,427` (`2.91%`), `Fashion` `220 / 8,241` (`2.67%`).
- **By funnel event type (pre-replay):** `view` `804 / 30,562` (`2.63%`), `add_to_cart` `116 / 4,702` (`2.47%`), `purchase` `27 / 1,022` (`2.64%`).
- **Verdict on bias:** Malformed rows occur uniformly at random (~`2.6%`) across all categories and funnel stages, so category cart-to-purchase ratios are unbiased. However, `27` malformed purchase rows represent ~`2.64%` of raw checkout attempts (`27 × GHS 2,188.65` mean order $\approx$ `GHS 59,093.55` of unparseable checkout rows routed to `quarantine` for Finance/web-team review rather than guessed).

## Findings, ranked by risk

Findings are ranked by **danger to Nana's headline flash-sale decision and Finance purchase reconciliation** (`RISK_REGISTER.md`).

### F-01: Whole-afternoon file re-uploads, intra-file repeats, and PRNG-reseed ID collisions (`H3`, `H1`, cross-run seed) — Severity: Critical (Score 25/25)

- **What it is:** Identical or colliding `event_id`s arrive three ways: whole CSV batches re-uploaded under new filenames (`--replay`, `H3`), exact rows repeated 1–4 times inside the same CSV (`H1`), and separate invocations of `event_generator.py --cohort cohort_1` re-seeding `random.Random("kloudkart::cohort_1")` from batch 1 so the first 60 files of Run 2 reuse the `event_id`s of Run 1 with shifted timestamps.
- **How I detected it:** Grouped landed rows by `event_id` and SHA/hex file body across `690` files in `jobs/bench/profile_feed.py` and queried `duplicate_events` in PostgreSQL.
- **Scale:** `22,790` duplicate valid rows out of `54,774` landed rows (`41.61%`): `17,903` from the `230` re-uploaded files (`H3`), `4,595` from cross-run PRNG reseed collision, and `225` (`356` post-replay) intra-file exact repeats (`H1` across ~22% of files).
- **Effect on the client's number:** Without unbounded `event_id` deduplication AND inserted-only scoreboard deltas, re-uploading 230 afternoon files inflates raw and scoreboard counts by `+17,903` events (+58.8%) and adds ~`GHS 1.11M` in phantom duplicate purchase revenue—Nana's #1 fear. Notably, a Spark watermark (`dropDuplicates` with 25-min watermark) would forget morning `event_id`s and fail on an afternoon re-upload.
- **What I did about it:** Enforced `events(event_id)` `PRIMARY KEY` (`ON CONFLICT DO NOTHING RETURNING`) and incremented `scoreboard` strictly from the `inserted` CTE inside one PostgreSQL transaction alongside `processed_batches(query_id, batch_id)`. Proven live: `events_md5` (`bfd709c3d315a5c8fc26106870b0d477`) and `scoreboard_md5` (`67957e736b3a7655075b0d6aad41554c`) stayed unchanged across all `230` replayed files.
- **Residual risk:** Low; PostgreSQL B-tree primary-key index grows ~2.3 M keys/day (~120 MB/day), requiring monthly partition/archival policy once retention exceeds 90 days.

### F-02: Prices mixed in Ghana pesewas (`GHp`, ×100) alongside `GHS` (`H9`) — Severity: Critical (Score 20/25)

- **What it is:** Roughly `1.14%` of rows record `currency = 'GHp'` with `unit_price` multiplied by `100` (e.g., `245868` pesewas instead of `2458.68` GHS).
- **How I detected it:** Grouped `currency` and compared `unit_price` against each product's modal `GHS` catalogue price across `9001–9026` in `jobs/bench/profile_feed.py`.
- **Scale:** `416` rows pre-replay (`1.14%` of `36,375` rows).
- **Effect on the client's number:** Summing `quantity × unit_price` without dividing `GHp` by `100` inflates clean purchase revenue by **`+GHS 3,229,028.55`** (`GHS 1,884,427.03` → `GHS 5,113,455.58`, a **2.71× overstatement**) and breaks Finance parity immediately.
- **What I did about it:** Normalized `GHp` rows via `Decimal(unit_price) / Decimal(100)` into `events.unit_price_ghs` while preserving `raw_currency` for audit.
- **Residual risk:** Unknown currencies outside `{'GHS', 'GHp'}` are rejected to `quarantine` (`unknown_currency`) rather than guessed.

### F-03: Old `event_id`s re-sent with altered payloads (`H2`) — Severity: High (Score 16/25)

- **What it is:** In ~14% of files after warm-up, 1–3 previously emitted `event_id`s reappear attached to a different shopper session, product, and price.
- **How I detected it:** Joined duplicate `event_id` arrivals against the first-seen payload signature in `jobs/bench/profile_feed.py` and `write_batch.py`.
- **Scale:** `67` intra-run conflicts in the 20-minute normal run (`0.21%` of normal rows).
- **Effect on the client's number:** Choosing "last-seen wins" (`DO UPDATE`) instead of "first-seen wins" (`DO NOTHING`) mutates settled historical purchases by **`+GHS 2,702.68`** (`evidence/phase1_profile_before_replay.json`) and would force complex retractions on already-reported scoreboard minutes.
- **What I did about it:** Enforced first-seen wins (`ON CONFLICT (event_id) DO NOTHING`) and logged every altered conflict into `duplicate_events` with `reason = 'resent_id_different_payload'` so upstream ID generation bugs can be audited.
- **Residual risk:** If the storefront ever intentionally issues legitimate order amendments under the same `event_id`, first-seen wins would ignore the amendment until an explicit `event_version` column is introduced.

### F-04: Corrupted price strings—including deceptive `"GHS 240.00"` and `"1,240.00"` constants (`H10`) — Severity: High (Score 16/25)

- **What it is:** `unit_price` contains `"GHS 240.00"` (`54` rows), `"1,240.00"` (`49` rows), `"<empty>"` (`46` rows), `"null"` (`44` rows), and `"N/A"` (`38` rows). Crucially, comparing the `103` rows containing `"GHS 240.00"` or `"1,240.00"` against the 26-SKU catalogue (`9001–9026`, where every SKU has a single fixed price such as `9001 -> GHS 2,458.68`, `9013 -> GHS 6,083.35`) proved **`103 / 103` (`100%`) disagree with that SKU's actual price**—they are hardcoded corrupted placeholders, not formatted real prices!
- **How I detected it:** Regex cast check paired with a product-catalogue price consistency check (`bad_price_recoverable_mismatch = 103` out of `103`).
- **Scale:** `231` rows pre-replay (`0.635%`); `328` rows post-replay.
- **Effect on the client's number:** Naive cast crashes the streaming job; naive string-stripping (`replace("GHS","").replace(",","")`) injects fake `GHS 240` / `GHS 1,240` prices into `103` events instead of true SKU prices.
- **What I did about it:** Enforced strict numeric regex `^\d+(\.\d+)?$` (`> 0`) and quarantined all `231` (`328` post-replay) rows under `reason = 'bad_price_string'`.
- **Residual risk:** Legitimate future upstream formatting changes (adding thousands separators) would be quarantined loudly rather than silently mispriced.

### F-05: Headerless CSV files (`H4`) and 13-column schema drift (`H6`) — Severity: High (Score 16/25)

- **What it is:** `15` of `690` files (`2.17%`, `11` pre-replay) omit the CSV header row completely, and `10` of `690` files (`1.45%`, `6` pre-replay) append an undocumented 13th column `ab_variant` (`A`, `B`, or blank).
- **How I detected it:** Inspected raw line 1 (`startswith("event_id,")`) and parsed field counts across every file.
- **Scale:** `15` headerless files (`15` first-line shopper events at risk) and `10` 13-column files (~`800` rows).
- **Effect on the client's number:** Reading with Spark `.option("header", "true")` silently consumes the first real event of every headerless file as column names (dropping `15` real events and breaking schema alignment if paired with strict 12-column enforcement).
- **What I did about it:** Configured Spark CSV with an explicit 14-field `StructType` (`12` core + `ab_variant` + `_extra_col`), `.option("header", "false")`, and row-level header filtering (`is_header_fields`), preserving 100% of headerless first rows and storing `ab_variant`.
- **Residual risk:** If upstream reorders columns without a header, positional CSV parsing cannot detect column swaps without value-domain checks (which our `event_id` regex, timestamp parser, and product catalogue checks provide).

### F-06: Non-atomic in-place file writes (`H5`) and Windows bind-mount folder listing drift — Severity: High (Score 16/25)

- **What it is:** While 98% of files write to `.events_*.partial` and atomically rename, ~2% copy in place (`shutil.copyfile`), briefly exposing a `0`-byte or half-copied `.csv` file; simultaneously, listing `./landing` across the Windows/WSL2 bind mount took **`2,839 ms` at `460` files (`~6.17 ms/file`)** in Spark `FileStreamSource` logs.
- **How I detected it:** Polled `./landing` `591,351` times during the 20-minute run (`evidence/phase1_atomic_watch.json`), catching **`4` files at `first_size = 0` bytes** before growing to `6,786–12,825` bytes (`events_000156`, `events_000232`, `events_000291`, `events_000315`), and captured Spark's `WARN FileStreamSource: Listed 460 file(s) in 2839 ms`.
- **Scale:** ~2% of files copied non-atomically (`4` caught mid-truncation at `0` bytes); listing drift `~6.17 ms/file` on Windows bind mount.
- **Effect on the client's number:** A file read mid-copy loses rows permanently once Spark records its filename in `offsets/N`; unchecked bind-mount listing drift pushes batch overhead $a(t) = a_0 + c \cdot N(t)$ past `15 s` (`2T > 30 s` SLA breach) once `landing/` exceeds ~2,400 files (~2 hours of normal operation).
- **What I did about it:** Added `_read_settled_disk_fields` in `jobs/stream_events.py` (waits until `.partial` clears and re-reads settled disk lines if Spark scanned a shorter mid-copy snapshot), and scheduled Phase 3 A/B measurement of `cleanSource=archive` and in-Docker volume storage.
- **Residual risk:** Network/SMB share stalls longer than `250 ms` during an in-place copy still require upstream producer fix (atomic rename mandatory in data contract).

### F-07: Non-positive quantities (`H11`), missing/unknown products (`H12`), blank sessions (`H13`), bad timestamps (`H14`), and truncated rows (`H7`) — Severity: Medium-High (Score 15/25)

- **What it is:** Five row-level contract violations: `quantity <= 0` (`0, -1, -2`), blank `product_id` or uncatalogued `product_id` (`50000–59999`), empty `session_id`, invalid timestamps (`""`, `0000-00-00 00:00:00`, `not_a_date`, `2026-13-45 99:99:99`), and truncated lines (`4–11` fields).
- **How I detected it:** Column-by-column validation in `jobs/bench/profile_feed.py` and `jobs/feed_schema.py`.
- **Scale (pre-replay / post-replay):** `non_positive_quantity`: `203 / 306` (`0.56%`); `blank_session_id`: `159 / 226` (`0.44%`); `missing_product_id`: `147 / 219` (`0.40%`); `unknown_product_id`: `106 / 165` (`0.29%`); `bad_event_time`: `101 / 151` (`0.28%`); `truncated_row`: `89 / 137` (`0.24%`).
- **Effect on the client's number:** Negative quantities (`-1, -2`) subtract valid revenue from Nana's totals; bad timestamps crash naive SQL `CAST`s; unknown SKU IDs pollute category rollups.
- **What I did about it:** Quarantined every violating row into `quarantine` with its specific reason and database `CHECK` constraints enforcing `quantity > 0` and `unit_price_ghs > 0` on `events`.
- **Residual risk:** Quarantined rows (~`2.80%` total) require a daily ops review query so genuine checkout bugs are fixed upstream.

### F-08: Bimodal late-arriving events up to 30 hours old (`H8`) — Severity: Medium (Score 12/25)

- **What it is:** Measured lateness ($\ell = \text{landed\_at} - \text{event\_time}$) across `25,920` unique valid events in the 20-minute normal run shows three distinct populations: `96.23%` within `60 s` (`p50 = 13.68 s`, `p95 = 25.90 s`; note `dd/mm/yyyy HH:MM` truncates seconds, extending normal `0–25 s` events up to `84 s`), a medium-late tail from `2–24 min` (`p99 = 1,200.11 s`, `p99.5 = 1,440.04 s`), and a sharp gap from `24 min` to `2 hours` followed by a multi-hour tail up to `30.0 hours` (`108,000.54 s`).
- **How I detected it:** Empirical CDF of `file_mtime - parsed_event_time` in `evidence/phase1_profile_before_replay.json`:
  - $\le 60\text{ s}$: `96.231%` (`977` rows beyond) | $\le 5\text{ min}$: `96.995%` (`779` beyond) | $\le 15\text{ min}$: `98.345%` (`429` beyond) | **$\le 25\text{ min}$ (`1,500 s`): `99.591%` (`106` rows beyond, `0.409%`)** | $\le 60\text{ min}$ & $\le 2\text{ h}$: still `99.591%` (`106` rows beyond).
- **Scale:** `977` events (`3.77%`) arrive `> 1 min` late; `106` events (`0.409%`) arrive `> 25 min` late (`2–30 hours`, including `1` purchase order dated `2026-12-17` worth `GHS 2,458.68` and `2` late purchases on `2026-12-18`).
- **Effect on the client's number:** Dropping events later than $\theta = 25\text{ min}$ from `events` would lose `GHS 2,458.68` on `2026-12-17` and break Finance parity; conversely, a Spark stateful watermark at `2 h` gains `0.000%` coverage over `25 min` while holding 4.8× larger state.
- **What I did about it:** Chose **$\theta = 1,500\text{ s}$ (`25 minutes`, $F(\theta) = 99.591\%$)** at the exact empirical CDF knee; accepted **100% of valid late rows** into `events` and PostgreSQL `scoreboard` (updating historical minutes accurately for Finance parity) while flagging `is_late_beyond_theta = TRUE` (`106` rows, `late_beyond_theta_count` on `scoreboard`) so minutes older than 25 minutes are marked settled with explicit late-arrival visibility.
- **Residual risk:** Analysts reading a minute bucket `< 25` minutes old may see minor upward revisions (~`3.36%` medium-late traffic) until the 25-minute settlement horizon passes.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| **Four different `event_time` formats** (`28,907` `YYYY-MM-DD HH:MM:SS`; `4,703` ISO `+00:00`; `1,978` epoch ms; `597` `dd/mm/yyyy HH:MM` pre-replay) | Mixed string and integer epoch representations look like corrupt timestamps (`dd/mm/yyyy HH:MM` also lacks `:SS`) | All four represent valid UTC timestamps from different storefront/export code paths; deterministic multi-format parsing recovers 100% without ambiguity |
| **11 distinct `event_type` spellings** (`view`, `View`, `PAGE_VIEW`, `product_view`; `add_to_cart`, `cart_add`, `AddToCart`; `purchase`, `Purchase`, `PURCHASE`, `checkout`) | Raw `GROUP BY event_type` fragments the funnel into 11 broken series | Every spelling maps cleanly 1-to-1 onto Kloud Kart's three canonical funnel stages (`view`, `add_to_cart`, `purchase`) |
| **9 `category` case, ampersand, and trailing-space variants** (`phones & accessories` `45`, `fashion` `41`, `Phones and accessories` `36`, `Groceries ` `31`, `PHONES AND ACCESSORIES` `30`) | Raw `GROUP BY category` splits `Phones and Accessories` into four rows and `Groceries` into two | Trimming whitespace, lowercasing, and mapping `&` → `and` resolves 100% of rows into the 4 canonical categories |
| **`42.22%` blank `customer_id`** (`15,359` of `36,375` pre-replay rows) | High null rate in an ID column looks like missing-key corruption (and naive CSV `None` checks could misclassify it as truncated) | Unauthenticated guest shoppers browsing and checking out; `session_id` tracks their funnel, so `customer_id IS NULL` is preserved validly |
| **Commas inside `city` values** (`"Accra, Greater Accra"` `14` rows, plus 8 other `", Greater Accra"` variants = `76` rows pre-replay) | Naive `line.split(",")` shifts columns right and breaks `unit_price`/`currency` | Properly RFC-4180 quoted in the CSV; standard CSV parsers (`csv.reader` and Spark CSV) read it cleanly as a single `city` string |
| **`Lagos` in `city` column** (`3,654` rows + `8` `"Lagos, Greater Accra"`, ~`10.1%`) | Kloud Kart is Ghana-based, so a Nigerian city looks like test or foreign junk data | Plausible West African cross-border e-commerce traffic paying in `GHS`; valid shopper activity kept in analytics |
| **Out-of-order rows within files & variable batch sizes (`40–125` rows/file)** | Rows inside a file are shuffled rather than sorted by `event_time`, and file sizes jump 3× | Micro-batch shuffling and uniform `40–120` (+ duplicates) batching are normal web-tier flush behavior; keying by `event_id` and `event_minute` handles arbitrary row order |
| **Local time in filenames vs. UTC `event_time`** (`events_000063_20261218T123008.csv`) | Mixing local wall-clock filenames with UTC payload timestamps shifts hours in non-UTC regions | Ghana (`Africa/Accra`) observes UTC+00:00 year-round with no daylight saving (and our container/host skew is `< 0.15 s`), so both clocks align; pipeline uses file `mtime` in UTC rather than parsing filenames |

## Could not verify

1. **True SKU prices for the `103` rows carrying `"GHS 240.00"` or `"1,240.00"` (`H10`) — why not infer from `product_id`?** Although every `product_id` (`9001–9026`) had one constant price in the simulator, in real production flash sales unit prices change dynamically with promo codes and flash discounts—imputing catalogue list price onto a flash-sale checkout could misstate actual money collected by Finance, so we quarantined them rather than imputing.
2. **Authentic customer orders vs. simulator corruption on the `67` altered-payload `H2` conflicts and `27` quarantined purchase rows:** Without access to Finance's payment-gateway ledger (`Paystack` / mobile-money settlement IDs), we cannot verify externally whether a quarantined purchase row or second `event_id` payload represented settled customer payment or pure web-tier telemetry corruption.
3. **Multi-day seasonal clock or midnight settlement cutoffs in Finance's ERP:** Our 20-minute run (`2026-12-18 12:25–13:01 UTC`, with late events reaching back `30 hours` into `2026-12-17`) verified UTC midnight bucketing `[A1]`, but confirming whether Finance closes daily mobile-money batches at `00:00 UTC` sharp or `23:59` gateway settlement time requires Finance sign-off before the fashion sale.
