#!/usr/bin/env python3
"""Step 2 & 3: 90-minute soak on submitted config (cleanSource=archive, docker_linux, bulk, p=4).

Timeline:
  - 0..40 min : normal cohort_1 feed (~26.3 ev/s)
  - 40..50 min: --flash-sale window (~57-61 ev/s)
  - 50..90 min: normal cohort_1 feed (~26.3 ev/s)
Freshness checker runs externally throughout (c=10s, k=2, m=2, R=15m -> Mailpit).
After 90-min soak finishes and reports p50/p95/max, slope, archived file count, and
0 flash-sale alerts, pauses Spark to force an SLA breach (> 30 s) and captures fire,
repeat-suppression, and clear timestamps.
"""
from __future__ import annotations

import datetime as dt
import json
import re
import shutil
import subprocess
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent


def sh(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, cwd=ROOT, text=True, capture_output=True, check=check)


def mailpit_request(method: str, path: str) -> dict:
    req = urllib.request.Request(f"http://localhost:8025{path}", method=method)
    with urllib.request.urlopen(req, timeout=5) as resp:
        body = resp.read().decode("utf-8").strip()
        if not body:
            return {}
        try:
            return json.loads(body)
        except ValueError:
            return {"raw": body}


def db_scalar(sql: str) -> str:
    return sh([
        "docker", "compose", "exec", "-T", "db", "psql", "-U", "kloudkart", "-d", "kloudkart", "-tAc", sql
    ]).stdout.strip()


def main() -> int:
    qid = "soak_90m_v1"
    landing_dir = f"/tmp/{qid}_landing"
    archive_dir = f"/tmp/{qid}_archive"
    checker_jsonl = f"/opt/kloudkart/checkpoints/{qid}_alerts.jsonl"

    sh(["docker", "compose", "restart", "spark"])
    sh(["docker", "compose", "--profile", "alerts", "up", "-d"])
    time.sleep(2)
    mailpit_request("DELETE", "/api/v1/messages")

    sh([
        "docker", "compose", "exec", "-T", "db", "psql", "-v", "ON_ERROR_STOP=1", "-U", "kloudkart", "-d", "kloudkart",
        "-c", "TRUNCATE events, scoreboard, quarantine, duplicate_events, processed_batches, ingest_log, pipeline_runs RESTART IDENTITY;"
    ])
    shutil.rmtree(ROOT / "checkpoints" / qid, ignore_errors=True)
    (ROOT / "checkpoints" / f"{qid}_progress.jsonl").unlink(missing_ok=True)
    (ROOT / "checkpoints" / f"{qid}_alerts.jsonl").unlink(missing_ok=True)

    sh(["docker", "compose", "exec", "-T", "spark", "sh", "-c", f"rm -rf {landing_dir} {archive_dir} && mkdir -p {landing_dir} {archive_dir}"])
    sh([
        "docker", "compose", "exec", "-d", "spark", "sh", "-c",
        f"spark-submit /opt/kloudkart/jobs/stream_events.py --query-id {qid} --shuffle-partitions 4 "
        f"--landing-dir {landing_dir} --clean-source archive --archive-dir {archive_dir} > /tmp/{qid}_driver.log 2>&1"
    ])
    for _ in range(45):
        out = sh(["docker", "compose", "exec", "-T", "spark", "sh", "-c", f"grep -c 'query_started' /tmp/{qid}_driver.log || true"], check=False).stdout.strip()
        if out and out != "0":
            break
        time.sleep(1)

    sh([
        "docker", "compose", "exec", "-d", "-e", f"LANDING_DIR={landing_dir}", "-e", "MAILPIT_HOST=mailpit", "spark", "sh", "-c",
        f"python3 /opt/kloudkart/jobs/freshness_check.py --threshold-s 30 --interval-s 10 "
        f"--fire-checks 2 --clear-checks 2 --repeat-minutes 15 --jsonl-out {checker_jsonl} > /tmp/{qid}_checker.log 2>&1"
    ])

    since_utc = dt.datetime.now(dt.timezone.utc).isoformat()
    print(f"[{since_utc}] Soak 0-40 min normal...", flush=True)
    sh(["docker", "compose", "exec", "-T", "spark", "python3", "/opt/kloudkart/event_generator.py", "--cohort", "cohort_1", "--out", landing_dir, "--minutes", "40"])

    flash_start = dt.datetime.now(dt.timezone.utc).isoformat()
    print(f"[{flash_start}] Soak 40-50 min FLASH SALE...", flush=True)
    sh(["docker", "compose", "exec", "-T", "spark", "python3", "/opt/kloudkart/event_generator.py", "--cohort", "cohort_1", "--out", landing_dir, "--flash-sale", "--minutes", "10"])
    flash_end = dt.datetime.now(dt.timezone.utc).isoformat()
    flash_emails = mailpit_request("GET", "/api/v1/messages").get("total", 0)

    print(f"[{flash_end}] Soak 50-90 min normal...", flush=True)
    sh(["docker", "compose", "exec", "-T", "spark", "python3", "/opt/kloudkart/event_generator.py", "--cohort", "cohort_1", "--out", landing_dir, "--minutes", "40"])
    soak_end = dt.datetime.now(dt.timezone.utc).isoformat()

    time.sleep(12)
    soak_emails = mailpit_request("GET", "/api/v1/messages").get("total", 0)
    archived_count = int(sh(["docker", "compose", "exec", "-T", "spark", "sh", "-c", f"find {archive_dir} -name 'events_*.csv' | wc -l"]).stdout.strip() or "0")
    remaining_count = int(sh(["docker", "compose", "exec", "-T", "spark", "sh", "-c", f"find {landing_dir} -name 'events_*.csv' | wc -l"]).stdout.strip() or "0")

    sh([
        "docker", "compose", "exec", "-T", "spark", "python3", "/opt/kloudkart/jobs/load_test.py",
        "--scenario", "soak_90min_with_flash",
        "--engine", "spark_4.1.3_p4_bulk_docker_linux_archive",
        "--query-id", qid,
        "--since-utc", since_utc,
        "--rate-asked", "26.32",
        "--progress-jsonl", f"/opt/kloudkart/checkpoints/{qid}_progress.jsonl",
        "--notes", f"90-min soak (40m normal + 10m flash + 40m normal); archived={archived_count}; flash_emails={flash_emails}",
        "--csv-out", "/opt/kloudkart/checkpoints/soak_measurements.csv",
        "--json-out", f"/opt/kloudkart/checkpoints/{qid}_metrics.json",
    ])
    shutil.copy2(ROOT / "checkpoints" / f"{qid}_metrics.json", ROOT / "evidence" / f"{qid}_metrics.json")
    shutil.copy2(ROOT / "checkpoints" / "soak_measurements.csv", ROOT / "evidence" / "soak_measurements.csv")

    # Step 3: Pause Spark to force SLA breach -> capture fire, repeat suppression, and clear
    print("=== Step 3: Pausing Spark to force freshness alert breach ===", flush=True)
    paused_at = dt.datetime.now(dt.timezone.utc).isoformat()
    sh(["docker", "compose", "exec", "-T", "spark", "sh", "-c", "pkill -TERM -f '[s]tream_events.py' || true"], check=False)
    time.sleep(2)
    sh(["docker", "compose", "exec", "-T", "spark", "python3", "/opt/kloudkart/event_generator.py", "--cohort", "cohort_1", "--out", landing_dir, "--max-batches", "3"])

    fired_at = None
    for _ in range(65):
        if mailpit_request("GET", "/api/v1/messages").get("total", 0) >= 1:
            fired_at = dt.datetime.now(dt.timezone.utc).isoformat()
            break
        time.sleep(1)

    time.sleep(22)
    emails_during_outage = mailpit_request("GET", "/api/v1/messages").get("total", 0)

    resumed_at = dt.datetime.now(dt.timezone.utc).isoformat()
    sh([
        "docker", "compose", "exec", "-d", "spark", "sh", "-c",
        f"spark-submit /opt/kloudkart/jobs/stream_events.py --query-id {qid} --shuffle-partitions 4 "
        f"--landing-dir {landing_dir} --clean-source archive --archive-dir {archive_dir} >> /tmp/{qid}_driver.log 2>&1"
    ])
    cleared_at = None
    for _ in range(65):
        if mailpit_request("GET", "/api/v1/messages").get("total", 0) >= 2:
            cleared_at = dt.datetime.now(dt.timezone.utc).isoformat()
            break
        time.sleep(1)

    sh(["docker", "compose", "exec", "-T", "spark", "sh", "-c", "pkill -TERM -f '[s]tream_events.py|[f]reshness_check.py' || true"], check=False)
    inbox = mailpit_request("GET", "/api/v1/messages")
    full_msgs = [mailpit_request("GET", f"/api/v1/message/{m['ID']}") for m in inbox.get("messages", [])]

    shutil.copy2(ROOT / "checkpoints" / f"{qid}_alerts.jsonl", ROOT / "evidence" / f"{qid}_alerts.jsonl")
    summary = {
        "soak_start_utc": since_utc,
        "flash_start_utc": flash_start,
        "flash_end_utc": flash_end,
        "soak_end_utc": soak_end,
        "files_archived": archived_count,
        "files_remaining_in_landing": remaining_count,
        "emails_during_flash_sale": flash_emails,
        "emails_during_entire_90m_soak": soak_emails,
        "breach_paused_at_utc": paused_at,
        "alert_fired_at_utc": fired_at,
        "emails_during_22s_sustained_outage": emails_during_outage,
        "resumed_at_utc": resumed_at,
        "alert_cleared_at_utc": cleared_at,
        "messages": [{"subject": m.get("Subject"), "text": m.get("Text")} for m in full_msgs],
    }
    (ROOT / "evidence" / "soak_90m_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    sh(["docker", "compose", "exec", "-T", "spark", "rm", "-rf", landing_dir, archive_dir], check=False)
    shutil.rmtree(ROOT / "checkpoints" / qid, ignore_errors=True)
    print("90-MIN SOAK & ALERT BREACH COMPLETE -> evidence/soak_90m_summary.json", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
