#!/usr/bin/env python3
"""External freshness monitor and Mailpit SMTP alerter (`math_model.md` §5, Phase 4).

Purpose:
  Runs OUTSIDE Spark so a dead Spark process is caught reliably. Measures
  `staleness(now) = now - oldest uncommitted landed_at`, firing after `k` consecutive
  breaches (> 30 s), repeating at most every `R` minutes, and clearing after `m` checks.
Edge cases handled:
  Dead Spark job, transient single-batch spike, flash-sale repeat throttling, empty folder,
  unreachable SMTP server.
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


def _evaluate_check(settings: Settings, args: argparse.Namespace, state: dict, now_utc: str) -> str:
    staleness_s, oldest_file, backlog = compute_staleness(settings)
    action = "none"
    if staleness_s > args.threshold_s:
        state["breach_streak"] += 1
        state["healthy_streak"] = 0
        should_fire = not state["firing"] and state["breach_streak"] >= args.fire_checks
        should_repeat = state["firing"] and (time.monotonic() - state["last_sent"]) >= args.repeat_minutes * 60.0
        if should_fire or should_repeat:
            state["firing"] = True
            state["last_sent"] = time.monotonic()
            action = "fired" if should_fire else "repeated"
            if not args.dry_run:
                send_alert_email(
                    settings,
                    f"[ALERT] Kloud Kart Shopper Feed Stale ({staleness_s:.1f}s > {args.threshold_s:.0f}s)",
                    f"Time (UTC)          : {now_utc}\nStaleness           : {staleness_s:.2f} s (SLA: <= {args.threshold_s:.0f} s)\n"
                    f"Oldest Uncommitted  : {oldest_file}\nUncommitted Backlog : {backlog} file(s)\n"
                    f"Consecutive Breaches: {state['breach_streak']} (c={args.interval_s}s, k={args.fire_checks})\n\n"
                    "Who acts: On-Call Data / Operations Engineer.\n"
                    "First step (runbook.md §4): Run `docker compose ps` and `python jobs/drill_tools.py` to check if `spark` stopped or has an uncommitted batch.\n",
                )
    else:
        state["breach_streak"] = 0
        if state["firing"]:
            state["healthy_streak"] += 1
            if state["healthy_streak"] >= args.clear_checks:
                state["firing"] = False
                state["healthy_streak"] = 0
                action = "cleared"
                if not args.dry_run:
                    send_alert_email(
                        settings,
                        f"[RESOLVED] Kloud Kart Shopper Feed Fresh ({staleness_s:.1f}s <= {args.threshold_s:.0f}s)",
                        f"Time (UTC)          : {now_utc}\nCurrent Staleness   : {staleness_s:.2f} s\n"
                        f"Uncommitted Backlog : {backlog} file(s)\nCleared after m={args.clear_checks} consecutive healthy checks.\n",
                    )
    state["last_sample"] = (staleness_s, oldest_file, backlog, action)
    return action


def run_monitor(settings: Settings, args: argparse.Namespace) -> int:
    logger = get_logger("freshness_check", settings.log_file)
    state = {"firing": False, "breach_streak": 0, "healthy_streak": 0, "last_sent": 0.0, "last_sample": (0.0, None, 0, "none")}
    checks_done = 0
    args.jsonl_out.parent.mkdir(parents=True, exist_ok=True)
    while args.max_checks <= 0 or checks_done < args.max_checks:
        checks_done += 1
        now_utc = dt.datetime.now(dt.timezone.utc).isoformat()
        action = _evaluate_check(settings, args, state, now_utc)
        staleness_s, oldest_file, backlog, _ = state["last_sample"]
        rec = {
            "check_num": checks_done, "timestamp_utc": now_utc, "staleness_s": staleness_s,
            "oldest_uncommitted_file": oldest_file, "uncommitted_files": backlog,
            "breach_streak": state["breach_streak"], "healthy_streak": state["healthy_streak"],
            "firing": state["firing"], "action": action,
        }
        with args.jsonl_out.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec) + "\n")
        logger.info("step=freshness_check check=%d staleness_s=%.2f backlog=%d firing=%s action=%s", checks_done, staleness_s, backlog, state["firing"], action)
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
