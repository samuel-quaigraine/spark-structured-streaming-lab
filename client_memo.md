# Memo to Nana

**From:** Data Engineering  
**Date:** 2026-12-18  
**Subject:** Live Shopper Trial Results, Double-Counting Audit, and Go-Live Recommendation

## What I found

**Bottom line:** The live shopper system is ready for Kloud Kart's fashion flash sale five weeks out. It delivers live category numbers well under your 30-second target (`95%` of files queryable in `0.70 s` to `11.65 s` across normal and flash-sale runs; see [latency_report.md](file:///c:/Users/SamuelQuaigraine/workspace2/spark-structured-streaming-lab/latency_report.md)), matches Finance to the cedi with **zero double-counting**, and survives file re-uploads and mid-batch crashes without you calling anyone.

**Important caveats up front:**
- **We caught two silent revenue traps in the storefront feed:** `1.14%` of rows arrived priced in pesewas rather than cedis (which would have inflated trial revenue by **+GHS 3,229,028.55**, or **+171%** above the true **GHS 1,884,427.03**), and `2.80%` of rows had broken prices, negative quantities, or missing session/product IDs. Every broken row is now isolated with a reason rather than guessed or dropped.
- **What I could not verify externally:** Whether the `27` broken purchase attempts (`~GHS 59,094` at average order value) and `67` conflicting duplicate event IDs (`GHS 2,702.68` difference) represent real customer payments—Finance's payment processor settlement report is needed to confirm. Also, all tests ran on our local server setup (`2 CPUs / 4 GiB` memory) using the web team's feed simulator rather than live storefront traffic.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Events queryable **≤ 30 s** after landing | **Met** (`0.70 s` flash sale; `11.65 s` 20-min normal) | [latency_report.md](file:///c:/Users/SamuelQuaigraine/workspace2/spark-structured-streaming-lab/latency_report.md) |
| **No double counting** (raw & scoreboard) | **Proven:** **Yes — safe on both** | [reconcile_report.html](file:///c:/Users/SamuelQuaigraine/workspace2/spark-structured-streaming-lab/reports/reconcile_report.html) |
| Survives out-of-order / re-sent files | **Proven** across `230` re-uploaded afternoon files (`0` diffs) | [data_findings.md](file:///c:/Users/SamuelQuaigraine/workspace2/spark-structured-streaming-lab/data_findings.md) |
| Live per-category scoreboard (~1 min) | **Built** (updates every few seconds, queryable in analytics database) | [reconcile_report.html](file:///c:/Users/SamuelQuaigraine/workspace2/spark-structured-streaming-lab/reports/reconcile_report.html) |
| System alert when numbers stop being fresh | **Built & tested** (fires in `~17 s` past 30 s; `0` flash-sale floods) | [runbook.md](file:///c:/Users/SamuelQuaigraine/workspace2/spark-structured-streaming-lab/runbook.md) |
| Answer on **whether the system is right-sized** | **Answered from measurements** (see below) | [latency_report.md](file:///c:/Users/SamuelQuaigraine/workspace2/spark-structured-streaming-lab/latency_report.md) |

**Plain yes-or-no on re-upload risk:** **No, re-uploading an afternoon's files cannot double-count your raw purchases or your category scoreboard.** Every shopper event carries a unique ID checked permanently by the analytics database, and the scoreboard updates *only* from brand-new events accepted in that batch—so re-sending `230` afternoon files (`17,903` valid duplicate events) left both raw revenue (`GHS 1,884,427.03`) and every scoreboard count completely unchanged.

## What I recommend

1. **Keep the current ordinary server (`2 CPUs / 4 GiB` memory)—do not buy cloud servers or a third-party dashboard.** At today's traffic (`26.3 events/s`), flash-sale traffic (`~61–64 events/s`), `3×` growth plus a flash sale (`170 events/s`), and even **`3,000 events/s` (`114×` today's volume)**, the lightweight 5-second folder reader finishes `95%` of files in **`4.90 to 5.89 seconds`** (more than 5× faster than your 30-second limit) and uses minimal memory. You do **not** need the heavy big-data engine anywhere below **`3,000 events/s`**; if traffic ever grows beyond that or we switch to a message queue, we can turn on the heavy engine in minutes without changing your database.
2. **Adopt the new cart-abandonment promotion alert (`improvement.md`) before the fashion sale:** It watches each category's rolling 15-minute cart-to-checkout ratio and alerts you within 15 minutes when shoppers load carts without buying—catching an under-sized discount in time to adjust it during the two-hour sale rather than reading about it next morning.
3. **Ask the web team to fix the pesewa currency mix and broken price strings upstream**, and schedule a 5-minute check against Finance's payment-gateway totals during week 1 of the trial.

## What I could not stand behind

- **Running a 1-minute folder check** as originally suggested: `95%` of files took up to `59.19 s`, which breaks your 30-second promise on more than half of all files.
- **Unarchived file accumulation on shared office folders:** Leaving thousands of old files in the active drop folder slows scanning linearly; archiving processed files (while keeping them for audit) is mandatory.
- **Traffic above `3,000 events/s` on a single small server** without moving to the heavy live-processing engine or a message queue.
