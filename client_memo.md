# Memo to Nana

**From:** Data Engineering  
**Date:** 2026-12-18  
**Subject:** Live Shopper Trial Results, Double-Counting Audit, and Go-Live Recommendation

## What I found

**Bottom line:** The live shopper system is ready for Kloud Kart's fashion flash sale five weeks out. It meets our freshness objective—**95% of files queryable in `≤ 30 s` with zero growing backlog** (`99.89%` within `30 s` across a 90-minute soak at `8.40 s` and `99.76%` even at `3,000 events/s`; see [latency_report.md](latency_report.md))—matches Finance to the cedi with **zero double-counting**, and survives file re-uploads and mid-batch crashes without you calling anyone.

**Important caveats up front:**
- **We caught two silent revenue traps in the storefront feed:** `1.14%` of rows arrived priced in pesewas rather than cedis (which would have inflated trial revenue by **+GHS 3,229,028.55**, or **+171%** above the true **GHS 1,884,427.03**), and `2.80%` of rows had broken prices, negative quantities, or missing session/product IDs. Every broken row is now isolated with a reason rather than guessed or dropped.
- **What I could not verify externally:** Whether the `27` broken purchase attempts (`~GHS 59,094` at average order value) and `67` conflicting duplicate event IDs (`GHS 2,702.68` difference) represent real customer payments—Finance's payment processor settlement report is needed to confirm. Also, all tests ran on our local server setup (`2 CPUs / 4 GiB` memory) using the web team's feed simulator rather than live storefront traffic.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Events queryable **≤ 30 s** after landing | **Met** (`0.70 s` flash sale; `11.65 s` 20-min normal) | [latency_report.md](latency_report.md) |
| **No double counting** (raw & scoreboard) | **Proven:** **Yes — safe on both** | [reconcile_report.html](reports/reconcile_report.html) |
| Survives out-of-order / re-sent files | **Proven** across `230` re-uploaded afternoon files (`0` diffs) | [data_findings.md](data_findings.md) |
| Live per-category scoreboard (~1 min) | **Built** (updates every few seconds, queryable in analytics database) | [reconcile_report.html](reports/reconcile_report.html) |
| System alert when numbers stop being fresh | **Built & tested** (`0` alerts across `90-min` soak + flash sale; fires & clears cleanly on pause) | [runbook.md](runbook.md) |
| Answer on **whether the system is right-sized** | **Answered from measurements** (see below) | [latency_report.md](latency_report.md) |

**Plain yes-or-no on re-upload risk:** **No, re-uploading an afternoon's files cannot double-count your raw purchases or your category scoreboard.** Every shopper event carries a unique ID checked permanently by the analytics database, and the scoreboard updates *only* from brand-new events accepted in that batch—so re-sending `230` afternoon files (`17,903` valid duplicate events) left both raw revenue (`GHS 1,884,427.03`) and every scoreboard count completely unchanged.

## What I recommend

1. **Keep the current ordinary server (`2 CPUs / 4 GiB` memory)—do not buy cloud servers or a third-party dashboard.** At today's traffic (`26.3 events/s`), flash-sale traffic (`~61–64 events/s`), `3×` growth plus a flash sale (`170 events/s`), and all the way up to **`6,000 events/s` (`228×` today's volume)**, the lightweight 5-second folder reader wins on speed at every step (`95%` of files in **`4.90 to 7.12 seconds`**, with `0` files over `30 s`) and only breaks at **`12,000 events/s`** (when the database writer saturates near `9,838 events/s`). On a single machine, the heavy live-processing engine is not needed for speed (it breaks earlier at `4,000 events/s`); its value is safe crash replay, strict input checks, and easy growth if we later adopt a message queue or multiple servers.
2. **Adopt the new cart-abandonment promotion alert (`improvement.md`) before the fashion sale:** It watches each category's rolling 15-minute cart-to-checkout ratio and alerts you within 15 minutes when shoppers load carts without buying—catching an under-sized discount in time to adjust it during the two-hour sale rather than reading about it next morning.
3. **Ask the web team to fix the pesewa currency mix and broken price strings upstream**, and schedule a 5-minute check against Finance's payment-processor totals during week 1 of the trial.

## What I could not stand behind

- **Running a 1-minute folder check** as originally suggested: `95%` of files took up to `59.19 s`, which breaks your 30-second promise on more than half of all files.
- **Unarchived file accumulation on shared office folders:** Leaving thousands of old files in the active drop folder slows scanning linearly; archiving processed files (while keeping them for audit) is mandatory.
- **Traffic above `~9,800–12,000 events/s` on a single small server** without moving to multiple servers or a message queue.
