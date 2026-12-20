#!/usr/bin/env python3
"""Controlled Phase 3 A/B tuning experiments (one change at a time, Spark restarted each run).

Experiments (alternated A/B pairs, Lab 05A verified stopped, `./landing` untouched):
  1. Write strategy  : `row_loop` vs `bulk` (`COPY` staging) at `--rate 81` (3x normal)
  2. Shuffle parts   : `spark.sql.shuffle.partitions` `4` vs `8` (`4 -> 8 -> 4 -> 8` alternated) at `--rate 170`
  3. Storage/listing : Windows bind mount (pre-populated 500 files) vs bind mount `cleanSource=archive`
                       vs in-Docker Linux filesystem (`/tmp/docker_landing`) at `--rate 81`
"""
from __future__ import annotations

import datetime as dt
import json
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
ACHIEVED_RE = re.compile(r"achieved\s+([\d,]+)\s+events/s")
WRITTEN_RE = re.compile(r"(\d+)\s+file\(s\),\s+(\d+)\s+row\(s\)\s+written")


def sh(cmd: list[str], check: bool = True, env_extra: dict | None = None) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, cwd=ROOT, text=True, capture_output=True, check=check)


def assert_05a_stopped() -> None:
    ps = sh(["docker", "ps", "--format", "{{.Names}}"]).stdout.splitlines()
    bad = [n for n in ps if "distributed-batch-processing" in n or n.startswith("kk-")]
    if bad:
        raise RuntimeError(f"Lab 05A containers running during measurement: {bad}")


def reset_bench_db_for_query(qid: str) -> None:
    sql = (
        f"DELETE FROM ingest_log WHERE query_id = '{qid}'; "
        f"DELETE FROM processed_batches WHERE query_id = '{qid}';"
    )
    sh(["docker", "compose", "exec", "-T", "db", "psql", "-U", "kloudkart", "-d", "kloudkart", "-c", sql])


def clear_all_tables() -> None:
    sh([
        "docker", "compose", "exec", "-T", "db", "psql", "-U", "kloudkart", "-d", "kloudkart",
        "-c", "TRUNCATE events, scoreboard, quarantine, duplicate_events, processed_batches, ingest_log, pipeline_runs RESTART IDENTITY;"
    ])


def run_single_ab_trial(
    scenario: str,
    qid: str,
    rate: int,
    minutes: float,
    shuffle_parts: int = 4,
    write_mode: str = "bulk",
    storage_mode: str = "docker_linux",
    preseed_bind_files: int = 0,
    notes: str = "",
) -> dict:
    print(f"\n>>> Starting {scenario} (qid={qid}, rate={rate}, min={minutes}, parts={shuffle_parts}, write={write_mode}, storage={storage_mode})", flush=True)
    assert_05a_stopped()
    sh(["docker", "compose", "restart", "spark"])
    clear_all_tables()

    host_ckpt = ROOT / "checkpoints" / qid
    host_prog = ROOT / "checkpoints" / f"{qid}_progress.jsonl"
    shutil.rmtree(host_ckpt, ignore_errors=True)
    host_prog.unlink(missing_ok=True)

    if storage_mode == "docker_linux":
        container_landing = f"/tmp/{qid}_landing"
        sh(["docker", "compose", "exec", "-T", "spark", "sh", "-c", f"rm -rf {container_landing} && mkdir -p {container_landing}"])
        clean_flag = "off"
        archive_arg = ""
    else:
        host_bind_dir = ROOT / "checkpoints" / f"{qid}_landing"
        host_arch_dir = ROOT / "checkpoints" / f"{qid}_archive"
        shutil.rmtree(host_bind_dir, ignore_errors=True)
        shutil.rmtree(host_arch_dir, ignore_errors=True)
        host_bind_dir.mkdir(parents=True, exist_ok=True)
        if preseed_bind_files > 0:
            # Copy existing landed files into isolated bind-mount benchmark folder to measure N=500 listing cost without touching ./landing
            src_files = sorted((ROOT / "landing").glob("events_*.csv"))[:preseed_bind_files]
            for sf in src_files:
                shutil.copy2(sf, host_bind_dir / sf.name)
        container_landing = f"/opt/kloudkart/checkpoints/{qid}_landing"
        clean_flag = "archive" if storage_mode == "bind_archive" else "off"
        archive_arg = f"--archive-dir /opt/kloudkart/checkpoints/{qid}_archive" if clean_flag == "archive" else ""

    # Launch Spark streaming query and wait until query_started appears in log before starting timed generator
    start_cmd = (
        f"KLOUDKART_WRITE_MODE={write_mode} "
        f"spark-submit /opt/kloudkart/jobs/stream_events.py "
        f"--query-id {qid} --shuffle-partitions {shuffle_parts} "
        f"--landing-dir {container_landing} --clean-source {clean_flag} {archive_arg} "
        f"> /tmp/{qid}_driver.log 2>&1"
    )
    sh(["docker", "compose", "exec", "-d", "spark", "sh", "-c", start_cmd])

    # Wait for Spark query initialization (and preseed drain if preseeded)
    for _ in range(45):
        out = sh(["docker", "compose", "exec", "-T", "spark", "sh", "-c", f"grep -c 'query_started' /tmp/{qid}_driver.log || true"], check=False).stdout.strip()
        if out and out != "0":
            break
        time.sleep(1)

    if preseed_bind_files > 0:
        for _ in range(60):
            cnt = sh([
                "docker", "compose", "exec", "-T", "db", "psql", "-U", "kloudkart", "-d", "kloudkart",
                "-tAc", f"SELECT COUNT(*) FROM ingest_log WHERE query_id='{qid}';"
            ]).stdout.strip()
            if cnt.isdigit() and int(cnt) >= preseed_bind_files:
                break
            time.sleep(1)

    since_utc = dt.datetime.now(dt.timezone.utc).isoformat()
    t_gen0 = time.perf_counter()
    if storage_mode == "docker_linux":
        gen_res = sh([
            "docker", "compose", "exec", "-T", "spark", "python3", "/opt/kloudkart/event_generator.py",
            "--cohort", "cohort_1", "--out", container_landing,
            "--rate", str(rate), "--minutes", str(minutes),
        ])
    else:
        gen_res = sh([
            sys.executable, "event_generator.py",
            "--cohort", "cohort_1", "--out", str(ROOT / "checkpoints" / f"{qid}_landing"),
            "--rate", str(rate), "--minutes", str(minutes),
        ])
    gen_elapsed = max(time.perf_counter() - t_gen0, 1e-3)

    m_ach = ACHIEVED_RE.search(gen_res.stdout)
    m_wrt = WRITTEN_RE.search(gen_res.stdout)
    files_written = int(m_wrt.group(1)) if m_wrt else 0
    rows_written = int(m_wrt.group(2)) if m_wrt else 0
    achieved_eps = float(m_ach.group(1).replace(",", "")) if m_ach else round(rows_written / gen_elapsed, 2)
    expected_total_files = preseed_bind_files + files_written

    # Wait up to 45s for remaining in-flight batches to commit
    for _ in range(45):
        cnt = sh([
            "docker", "compose", "exec", "-T", "db", "psql", "-U", "kloudkart", "-d", "kloudkart",
            "-tAc", f"SELECT COUNT(*) FROM ingest_log WHERE query_id='{qid}';"
        ]).stdout.strip()
        if cnt.isdigit() and int(cnt) >= expected_total_files:
            break
        time.sleep(1)

    # Record via jobs/load_test.py inside spark container
    json_name = f"ab_{qid}.json"
    lt_res = sh([
        "docker", "compose", "exec", "-T", "spark", "python3", "/opt/kloudkart/jobs/load_test.py",
        "--scenario", scenario,
        "--engine", f"spark_4.1.3_p{shuffle_parts}_{write_mode}_{storage_mode}",
        "--query-id", qid,
        "--since-utc", since_utc,
        "--rate-asked", str(rate),
        "--rate-achieved", str(achieved_eps),
        "--progress-jsonl", f"/opt/kloudkart/checkpoints/{qid}_progress.jsonl",
        "--start-files-offset", str(preseed_bind_files),
        "--notes", notes,
        "--csv-out", "/opt/kloudkart/checkpoints/ab_measurements.csv",
        "--json-out", f"/opt/kloudkart/checkpoints/{json_name}",
    ])
    sh(["docker", "compose", "exec", "-T", "spark", "sh", "-c", "pkill -TERM -f '[s]tream_events.py' || true"], check=False)

    # Clean temporary benchmark files in checkpoints/ while preserving JSON & CSV outputs
    if storage_mode != "docker_linux":
        shutil.rmtree(ROOT / "checkpoints" / f"{qid}_landing", ignore_errors=True)
        shutil.rmtree(ROOT / "checkpoints" / f"{qid}_archive", ignore_errors=True)
    else:
        sh(["docker", "compose", "exec", "-T", "spark", "rm", "-rf", container_landing])
    shutil.rmtree(host_ckpt, ignore_errors=True)

    src_json = ROOT / "checkpoints" / json_name
    dst_json = ROOT / "evidence" / json_name
    if src_json.exists():
        shutil.copy2(src_json, dst_json)
    print(lt_res.stdout, flush=True)
    return json.loads(dst_json.read_text(encoding="utf-8"))


def main() -> int:
    (ROOT / "checkpoints" / "ab_measurements.csv").unlink(missing_ok=True)
    results = []

    # 1. Alternated A/B pair: row_loop vs bulk (1.5 min each, A -> B -> A -> B at rate=340, above row_loop's ~227 ev/s predicted capacity!)
    results.append(run_single_ab_trial("AB1a_write_row_loop", "ab_rowloop_1", rate=340, minutes=1.5, write_mode="row_loop", notes="A1: row-by-row SQL round trips at 340 ev/s"))
    results.append(run_single_ab_trial("AB1b_write_bulk_copy", "ab_bulk_1", rate=340, minutes=1.5, write_mode="bulk", notes="B1: COPY temp table + set-based CTE at 340 ev/s"))
    results.append(run_single_ab_trial("AB1c_write_row_loop_rep2", "ab_rowloop_2", rate=340, minutes=1.5, write_mode="row_loop", notes="A2: alternated repeat row-loop at 340 ev/s"))
    results.append(run_single_ab_trial("AB1d_write_bulk_copy_rep2", "ab_bulk_2", rate=340, minutes=1.5, write_mode="bulk", notes="B2: alternated repeat bulk COPY at 340 ev/s"))

    # 2. Alternated A/B pair: spark.sql.shuffle.partitions 4 vs 8 (1.5 min each, 4 -> 8 -> 4 -> 8 at rate=170)
    results.append(run_single_ab_trial("AB2a_partitions_4", "ab_part4_1", rate=170, minutes=1.5, shuffle_parts=4, notes="A1: shuffle.partitions=4"))
    results.append(run_single_ab_trial("AB2b_partitions_8", "ab_part8_1", rate=170, minutes=1.5, shuffle_parts=8, notes="B1: shuffle.partitions=8"))
    results.append(run_single_ab_trial("AB2c_partitions_4_rep2", "ab_part4_2", rate=170, minutes=1.5, shuffle_parts=4, notes="A2: alternated repeat partitions=4"))
    results.append(run_single_ab_trial("AB2d_partitions_8_rep2", "ab_part8_2", rate=170, minutes=1.5, shuffle_parts=8, notes="B2: alternated repeat partitions=8"))

    # 3. Storage & listing trap: Windows bind mount (pre-populated 500 files) vs bind+cleanSource=archive vs in-Docker Linux volume (1.5 min each at rate=81)
    results.append(run_single_ab_trial("AB3a_bind_mount_500files", "ab_bind_raw", rate=81, minutes=1.5, storage_mode="bind_raw", preseed_bind_files=500, notes="Windows bind mount with 500 pre-existing files"))
    results.append(run_single_ab_trial("AB3b_bind_mount_archive", "ab_bind_arch", rate=81, minutes=1.5, storage_mode="bind_archive", preseed_bind_files=500, notes="Windows bind mount + cleanSource=archive (500 files archived)"))
    results.append(run_single_ab_trial("AB3c_docker_linux_volume", "ab_linux_vol", rate=81, minutes=1.5, storage_mode="docker_linux", notes="In-Docker Linux filesystem (/tmp)"))

    shutil.copy2(ROOT / "checkpoints" / "ab_measurements.csv", ROOT / "evidence" / "ab_measurements.csv")
    (ROOT / "evidence" / "phase3_ab_summary.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
    print("\nALL A/B TRIALS COMPLETE -> evidence/ab_measurements.csv")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
