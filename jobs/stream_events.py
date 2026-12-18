#!/usr/bin/env python3
"""Kloud Kart Spark Structured Streaming job (folder CSV source and Kafka source).

Purpose:
  Continuously ingests landed CSV micro-batches (or Kafka messages) using an explicit
  schema, validates/normalizes rows, quarantines malformed records with reasons, and
  commits raw events + scoreboard deltas atomically in one PostgreSQL transaction.
"""
from __future__ import annotations

import argparse
import collections
import datetime as dt
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from config import Settings, get_logger, load_settings
from feed_schema import (
    CSV_COLUMN_NAMES, QuarantinedRow, ValidEvent, is_header_fields,
    parse_csv_line, spark_raw_csv_schema, validate_fields,
)
from write_batch import commit_microbatch


def _make_progress_listener(progress_path: Path, logger):
    from pyspark.sql.streaming import StreamingQueryListener  # type: ignore[import-not-found]

    class JsonlProgressListener(StreamingQueryListener):
        def onQueryStarted(self, event) -> None:
            logger.info("step=query_started id=%s run_id=%s", event.id, event.runId)

        def onQueryProgress(self, event) -> None:
            progress_path.parent.mkdir(parents=True, exist_ok=True)
            with progress_path.open("a", encoding="utf-8") as fh:
                fh.write(event.progress.json + "\n")

        def onQueryTerminated(self, event) -> None:
            logger.info("step=query_terminated id=%s exception=%s", event.id, event.exception)

    return JsonlProgressListener()


def _read_settled_disk_fields(landing_dir: Path, fname: str) -> list[list[str | None]]:
    """Wait briefly if `.fname.partial` still exists (H5 copyfile race) and parse full settled file."""
    partial = landing_dir / f".{fname}.partial"
    deadline = time.monotonic() + 0.25
    while partial.exists() and time.monotonic() < deadline:
        time.sleep(0.01)
    out: list[list[str | None]] = []
    for line in (landing_dir / fname).read_text(encoding="utf-8").splitlines():
        parsed = parse_csv_line(line)
        padded: list[str | None] = [parsed[i] if i < len(parsed) else None for i in range(len(CSV_COLUMN_NAMES))]
        if len(parsed) > len(CSV_COLUMN_NAMES):
            padded[-1] = parsed[len(CSV_COLUMN_NAMES) - 1]
        out.append(padded)
    return out


def _parse_folder_batch(rows: list, late_threshold_s: int, landing_dir: Path | None = None) -> tuple[list[ValidEvent], list[QuarantinedRow], dict]:
    by_file: dict[str, list] = collections.defaultdict(list)
    file_landed: dict[str, dt.datetime] = {}
    for r in rows:
        fname, mtime = r["_file_name"], r["_file_mtime"]
        file_landed[fname] = mtime.replace(tzinfo=dt.timezone.utc) if mtime.tzinfo is None else mtime.astimezone(dt.timezone.utc)
        by_file[fname].append(r)

    valid_out, quar_out = [], []
    for fname, frows in sorted(by_file.items()):
        frows.sort(key=lambda x: x["_row_ord"])
        field_lists = [[r[col] for col in CSV_COLUMN_NAMES] for r in frows]
        if landing_dir is not None and (landing_dir / fname).exists():
            settled = _read_settled_disk_fields(landing_dir, fname)
            if len(settled) > len(field_lists):
                field_lists = settled
        data_idx = 0
        for raw_idx, fields in enumerate(field_lists):
            if raw_idx == 0 and is_header_fields(fields):
                continue
            data_idx += 1
            outcome = validate_fields(fields, fname, data_idx, file_landed[fname], late_threshold_s)
            (valid_out if isinstance(outcome, ValidEvent) else quar_out).append(outcome)
    return valid_out, quar_out, file_landed


def _parse_kafka_batch(rows: list, late_threshold_s: int) -> tuple[list[ValidEvent], list[QuarantinedRow], dict]:
    valid_out, quar_out, file_landed = [], [], {}
    per_file_seq: dict[str, int] = collections.Counter()
    for r in sorted(rows, key=lambda x: (x["partition"], x["offset"])):
        ktime = r["timestamp"]
        landed = ktime.replace(tzinfo=dt.timezone.utc) if ktime.tzinfo is None else ktime.astimezone(dt.timezone.utc)
        batch_file = f"kafka_p{r['partition']}"
        for h in (r["headers"] or []):
            if h["key"] == "batch_file" and h["value"] is not None:
                batch_file = bytes(h["value"]).decode("utf-8", errors="replace")
                break
        file_landed.setdefault(batch_file, landed)
        per_file_seq[batch_file] += 1
        row_num = r["offset"] + 1 if batch_file.startswith("kafka_p") else per_file_seq[batch_file]
        raw_line = r["value_str"] or ""
        parsed = parse_csv_line(raw_line)
        if is_header_fields(parsed):
            continue
        padded: list[str | None] = [parsed[i] if i < len(parsed) else None for i in range(len(CSV_COLUMN_NAMES))]
        if len(parsed) > len(CSV_COLUMN_NAMES):
            padded[-1] = parsed[len(CSV_COLUMN_NAMES) - 1]
        outcome = validate_fields(padded, batch_file, row_num, landed, late_threshold_s, raw_payload=raw_line)
        (valid_out if isinstance(outcome, ValidEvent) else quar_out).append(outcome)
    return valid_out, quar_out, file_landed


def _build_source_stream(spark, settings: Settings, args: argparse.Namespace, landing_dir: Path):
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    if args.source == "folder":
        reader = (
            spark.readStream.format("csv").schema(spark_raw_csv_schema())
            .option("header", "false").option("mode", "PERMISSIVE")
            .option("nullValue", "\u0000").option("emptyValue", "")
            .option("maxFilesPerTrigger", str(args.max_files_per_trigger or settings.max_files_per_trigger))
        )
        if (args.clean_source or settings.clean_source) == "archive":
            archive_path = Path(args.archive_dir) if args.archive_dir else settings.archive_dir
            archive_path.mkdir(parents=True, exist_ok=True)
            reader = reader.option("cleanSource", "archive").option("sourceArchiveDir", str(archive_path))
        return reader.load(str(landing_dir)).select(
            *[F.col(c) for c in CSV_COLUMN_NAMES],
            F.col("_metadata.file_name").alias("_file_name"),
            F.col("_metadata.file_modification_time").alias("_file_mtime"),
        )
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
        .option("subscribe", settings.kafka_topic)
        .option("startingOffsets", "earliest").option("includeHeaders", "true")
        .load().select(F.col("partition"), F.col("offset"), F.col("timestamp"), F.col("headers"), F.col("value").cast("string").alias("value_str"))
    )


def build_and_run(settings: Settings, args: argparse.Namespace) -> int:
    from pyspark.sql import SparkSession, functions as F  # type: ignore[import-not-found]

    query_id = args.query_id or settings.query_id
    shuffle_parts = args.shuffle_partitions or settings.shuffle_partitions
    ckpt_path = Path(args.checkpoint_dir) if args.checkpoint_dir else (settings.checkpoint_dir / query_id)
    landing_dir = Path(args.landing_dir) if args.landing_dir else settings.landing_dir
    logger = get_logger("stream_events", settings.log_file)

    spark = SparkSession.builder.appName(f"kloudkart_{query_id}").config("spark.sql.shuffle.partitions", str(shuffle_parts)).config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(_make_progress_listener(settings.checkpoint_dir / f"{query_id}_progress.jsonl", logger))
    logger.info("step=stream_init status=start query_id=%s source=%s shuffle_partitions=%d checkpoint=%s theta_s=%d", query_id, args.source, shuffle_parts, ckpt_path, settings.late_threshold_seconds)

    def process_batch(batch_df, batch_id: int) -> None:
        rows = (batch_df.withColumn("_row_ord", F.monotonically_increasing_id()) if args.source == "folder" else batch_df).collect()
        if not rows:
            return
        valid_rows, quar_rows, file_landed = _parse_folder_batch(rows, settings.late_threshold_seconds, landing_dir) if args.source == "folder" else _parse_kafka_batch(rows, settings.late_threshold_seconds)
        if valid_rows or quar_rows:
            res = commit_microbatch(settings, query_id, batch_id, valid_rows, quar_rows, file_landed)
            logger.info("step=microbatch status=ok query_id=%s batch_id=%d files=%d in=%d ins=%d dup=%d qua=%d ms=%.2f sentinel_skip=%s", query_id, batch_id, len(file_landed), res["input_rows"], res["inserted"], res["duplicates"], res["quarantined"], res["duration_ms"], res["skipped_by_sentinel"])

    writer = _build_source_stream(spark, settings, args, landing_dir).writeStream.queryName(query_id).foreachBatch(process_batch).option("checkpointLocation", str(ckpt_path))
    query = (writer.trigger(availableNow=True) if args.available_now else writer).start()
    if args.run_seconds > 0 and not args.available_now:
        query.awaitTermination(args.run_seconds)
        query.stop()
    else:
        query.awaitTermination()
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="Kloud Kart Spark Structured Streaming pipeline.")
    ap.add_argument("--source", choices=["folder", "kafka"], default="folder")
    ap.add_argument("--query-id", default="")
    ap.add_argument("--checkpoint-dir", default="")
    ap.add_argument("--shuffle-partitions", type=int, default=0)
    ap.add_argument("--max-files-per-trigger", type=int, default=0)
    ap.add_argument("--landing-dir", default="")
    ap.add_argument("--archive-dir", default="")
    ap.add_argument("--clean-source", choices=["", "off", "archive"], default="")
    ap.add_argument("--available-now", action="store_true")
    ap.add_argument("--run-seconds", type=float, default=0.0)
    args = ap.parse_args()
    return build_and_run(load_settings(), args)


if __name__ == "__main__":
    raise SystemExit(main())
