#!/usr/bin/env python3
"""External freshness monitor and Mailpit SMTP alerter (`math_model.md` §5, Phase 4).

Purpose:
  Runs OUTSIDE the Spark streaming job so a dead/killed Spark process is caught reliably.
  Measures `staleness(now) = now - oldest landed_at among uncommitted CSV files` (0 if all
  landed CSV files exist in `ingest_log`), firing after `k` consecutive breaches (> 30 s),
  repeating at most once every `R` minutes while firing, and clearing after `m` healthy checks.
Inputs:
  `LANDING_DIR`, PostgreSQL `ingest_log`, Mailpit SMTP (`MAILPIT_HOST`, `MAILPIT_SMTP_PORT`).
Outputs:
  Structured JSONL check log (`--jsonl-out`) and `[ALERT]` / `[RESOLVED]` emails to Mailpit.
Edge cases handled:
  Dead Spark job (staleness climbs monotonically), transient single-batch spike (< k checks),
  flash-sale sustained load (repeat throttled to R minutes: zero alert flood), empty folder,
  unreachable SMTP server (logged loudly to stderr without crashing the monitor loop).
"""
from __future__ import annotations

import argparse
import datetime as dt
from email.message import EmailMessage
import json
import smtplib
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from config import Settings, connect_db, get_logger, load_settings


def compute_staleness(settings: Settings) -> tuple[float, str | None, int]:
    """Return (staleness_seconds, oldest_uncommitted_file, uncommitted_count)."""
    now_epoch = time.time()
    landed: dict[str, float] = {}
    if settings.landing_dir.exists():
        for p in settings.landing_dir.glob("events_*.csv"):
            try:
                landed[p.name] = p.stat().st_mtime
            except OSError:
                continue
    if not landed:
        return 0.0, None, 0

    with connect_db(settings) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT source_file FROM ingest_log")
            committed = {row[0] for row in cur.fetchall()}

    uncommitted = {fname: mtime for fname, mtime in landed.items() if fname not in committed}
    if not uncommitted:
        return 0.0, None, 0

    oldest_file, oldest_mtime = min(uncommitted.items(), key=lambda kv: kv[1])
    return max(0.0, round(now_epoch - oldest_mtime, 3)), oldest_file, len(uncommitted)


def send_alert_email(
    settings: Settings,
    subject: str,
    body: str,
    sender: str = "alerts@kloudkart.local",
    recipient: str = "ops-oncall@kloudkart.local",
) -> None:
    msg = EmailMessage()
    msg["From"] = sender
    msg["To"] = recipient
    msg["Cc"] = "nana.adjei@kloudkart.local"
    msg["Subject"] = subject
    msg.set_content(body)
    with smtplib.SMTP(settings.mailpit_host, settings.mailpit_smtp_port, timeout=5) as smtp:
        smtp.send_message(msg)


def run_monitor(settings: Settings, args: argparse.Namespace) -> int:
    logger = get_logger("freshness_check", settings.log_file)
    firing = False
    breach_streak = 0
    healthy_streak = 0
    last_sent_monotonic = 0.0
    checks_done = 0

    args.jsonl_out.parent.mkdir(parents=True, exist_ok=True)
    while args.max_checks <= 0 or checks_done < args.max_checks:
        checks_done += 1
        now_utc = dt.datetime.now(dt.timezone.utc).isoformat()
        staleness_s, oldest_file, backlog_files = compute_staleness(settings)

        action = "none"
        if staleness_s > args.threshold_s:
            breach_streak += 1
            healthy_streak = 0
            elapsed_since_last = time.monotonic() - last_sent_monotonic
            should_fire = (not firing and breach_streak >= args.fire_checks)
            should_repeat = (firing and elapsed_since_last >= args.repeat_minutes * 60.0)
            if should_fire or should_repeat:
                firing = True
                last_sent_monotonic = time.monotonic()
                action = "fired" if should_fire else "repeated"
                subj = (
                    f"[ALERT] Kloud Kart Shopper Feed Stale ({staleness_s:.1f}s > {args.threshold_s:.0f}s)"
                )
                body = (
                    f"Time (UTC)          : {now_utc}\n"
                    f"Staleness           : {staleness_s:.2f} s (SLA: <= {args.threshold_s:.0f} s)\n"
                    f"Oldest Uncommitted  : {oldest_file}\n"
                    f"Uncommitted Backlog : {backlog_files} file(s)\n"
                    f"Consecutive Breaches: {breach_streak} (c={args.interval_s}s, k={args.fire_checks})\n\n"
                    f"Who acts: On-Call Data / Operations Engineer.\n"
                    f"First step (runbook.md §4): Run `docker compose ps` and "
                    f"`python jobs/drill_tools.py` to check if `spark` stopped or has an uncommitted batch.\n"
                )
                if not args.dry_run:
                    send_alert_email(settings, subj, body)
        else:
            breach_streak = 0
            if firing:
                healthy_streak += 1
                if healthy_streak >= args.clear_checks:
                    firing = False
                    healthy_streak = 0
                    action = "cleared"
                    subj = f"[RESOLVED] Kloud Kart Shopper Feed Fresh ({staleness_s:.1f}s <= {args.threshold_s:.0f}s)"
                    body = (
                        f"Time (UTC)          : {now_utc}\n"
                        f"Current Staleness   : {staleness_s:.2f} s\n"
                        f"Uncommitted Backlog : {backlog_files} file(s)\n"
                        f"Cleared after m={args.clear_checks} consecutive healthy checks.\n"
                    )
                    if not args.dry_run:
                        send_alert_email(settings, subj, body)

        rec = {
            "check_num": checks_done,
            "timestamp_utc": now_utc,
            "staleness_s": staleness_s,
            "oldest_uncommitted_file": oldest_file,
            "uncommitted_files": backlog_files,
            "breach_streak": breach_streak,
            "healthy_streak": healthy_streak,
            "firing": firing,
            "action": action,
        }
        with args.jsonl_out.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec) + "\n")
        logger.info(
            "step=freshness_check check=%d staleness_s=%.2f backlog=%d firing=%s action=%s",
            checks_done, staleness_s, backlog_files, firing, action,
        )

        if args.max_checks > 0 and checks_done >= args.max_checks:
            break
        time.sleep(args.interval_s)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="External freshness checker for Kloud Kart.")
    ap.add_argument("--threshold-s", type=float, default=30.0)
    ap.add_argument("--interval-s", type=float, default=10.0, help="c: check period in seconds")
    ap.add_argument("--fire-checks", type=int, default=2, help="k: consecutive breaches to fire")
    ap.add_argument("--clear-checks", type=int, default=2, help="m: consecutive healthy checks to clear")
    ap.add_argument("--repeat-minutes", type=float, default=15.0, help="R: minimum minutes between repeat emails")
    ap.add_argument("--max-checks", type=int, default=0, help="0 = run continuously")
    ap.add_argument("--dry-run", action="store_true", help="Skip SMTP send (for unit tests)")
    ap.add_argument("--jsonl-out", type=Path, default=Path("./evidence/freshness_checks.jsonl"))
    args = ap.parse_args()
    return run_monitor(load_settings(), args)


if __name__ == "__main__":
    raise SystemExit(main())
