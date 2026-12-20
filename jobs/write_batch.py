#!/usr/bin/env python3
"""Atomic single-transaction PostgreSQL micro-batch writer for Kloud Kart.

Purpose:
  Commits one micro-batch inside ONE PostgreSQL transaction: `processed_batches` sentinel
  `(query_id, batch_id)`, `quarantine`, `events` (`ON CONFLICT DO NOTHING RETURNING`),
  `scoreboard` deltas from newly inserted rows only, `duplicate_events`, and `ingest_log`
  freshness stamped with end-of-transaction `clock_timestamp()`.
Edge cases handled:
  Empty batches, intra-batch duplicate IDs (H1), altered-payload resent IDs (H2),
  whole-file re-uploads (H3), Drill 1 crash replay, Drill 2 full-day re-read, and
  `KLOUDKART_WRITE_MODE=bulk|row_loop` toggle for Phase 3 A/B measurement.
"""
from __future__ import annotations

import collections
from collections.abc import Mapping
import os
import time

from config import Settings, connect_db
from feed_schema import QuarantinedRow, ValidEvent
from sql_queries import BULK_INSERT_EVENTS_AND_SCOREBOARD, LOG_CONFLICT_DUPLICATES, STAGING_DDL


def _split_intra_batch_duplicates(
    valid_rows: list[ValidEvent],
) -> tuple[list[ValidEvent], list[tuple]]:
    ordered = sorted(valid_rows, key=lambda r: (r.source_file, r.source_row_num))
    first_seen: dict[str, ValidEvent] = {}
    unique_candidates: list[ValidEvent] = []
    intra_dups: list[tuple] = []

    for ev in ordered:
        prev = first_seen.get(ev.event_id)
        if prev is None:
            first_seen[ev.event_id] = ev
            unique_candidates.append(ev)
            continue
        if ev.source_file == prev.source_file:
            reason = "same_file_repeat"
        elif ev.payload_signature() == prev.payload_signature():
            reason = "cross_file_replay"
        else:
            reason = "resent_id_different_payload"
        intra_dups.append((ev.event_id, ev.source_file, ev.source_row_num, reason, ev.landed_at))
    return unique_candidates, intra_dups


def _write_candidates_bulk(cur, candidates: list[ValidEvent]) -> tuple[dict[str, int], dict[str, int]]:
    cur.execute(STAGING_DDL)
    with cur.copy(
        "COPY staging_events (event_id, event_time, event_minute, session_id, customer_id, "
        "product_id, category, event_type, quantity, unit_price_ghs, raw_currency, device, "
        "city, ab_variant, source_file, source_row_num, landed_at, lateness_seconds, "
        "is_late_beyond_theta) FROM STDIN"
    ) as copy:
        for ev in candidates:
            copy.write_row((
                ev.event_id, ev.event_time, ev.event_minute, ev.session_id, ev.customer_id,
                ev.product_id, ev.category, ev.event_type, ev.quantity, ev.unit_price_ghs,
                ev.raw_currency, ev.device, ev.city, ev.ab_variant, ev.source_file,
                ev.source_row_num, ev.landed_at, ev.lateness_seconds, ev.is_late_beyond_theta,
            ))
    cur.execute(BULK_INSERT_EVENTS_AND_SCOREBOARD)
    ins_by_file: dict[str, int] = collections.Counter(row[1] for row in cur.fetchall())
    cur.execute(LOG_CONFLICT_DUPLICATES)
    dup_by_file: dict[str, int] = collections.Counter(row[0] for row in cur.fetchall())
    return ins_by_file, dup_by_file


def _write_candidates_row_loop(cur, candidates: list[ValidEvent]) -> tuple[dict[str, int], dict[str, int]]:
    ins_by_file: dict[str, int] = collections.Counter()
    dup_by_file: dict[str, int] = collections.Counter()
    for ev in candidates:
        cur.execute(
            "INSERT INTO events (event_id, event_time, event_minute, session_id, customer_id, "
            "product_id, category, event_type, quantity, unit_price_ghs, raw_currency, device, "
            "city, ab_variant, source_file, source_row_num, landed_at, lateness_seconds, "
            "is_late_beyond_theta) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) "
            "ON CONFLICT (event_id) DO NOTHING RETURNING event_id",
            (
                ev.event_id, ev.event_time, ev.event_minute, ev.session_id, ev.customer_id,
                ev.product_id, ev.category, ev.event_type, ev.quantity, ev.unit_price_ghs,
                ev.raw_currency, ev.device, ev.city, ev.ab_variant, ev.source_file,
                ev.source_row_num, ev.landed_at, ev.lateness_seconds, ev.is_late_beyond_theta,
            ),
        )
        if cur.fetchone() is not None:
            ins_by_file[ev.source_file] += 1
            rev = ev.quantity * ev.unit_price_ghs if ev.event_type == "purchase" else 0
            cur.execute(
                "INSERT INTO scoreboard (window_minute, category, event_type, event_count, "
                "revenue_ghs, late_beyond_theta_count, updated_at) VALUES (%s,%s,%s,1,%s,%s,clock_timestamp()) "
                "ON CONFLICT (window_minute, category, event_type) DO UPDATE SET "
                "event_count = scoreboard.event_count + 1, "
                "revenue_ghs = scoreboard.revenue_ghs + EXCLUDED.revenue_ghs, "
                "late_beyond_theta_count = scoreboard.late_beyond_theta_count + EXCLUDED.late_beyond_theta_count, "
                "updated_at = clock_timestamp()",
                (ev.event_minute, ev.category, ev.event_type, rev, 1 if ev.is_late_beyond_theta else 0),
            )
        else:
            cur.execute(
                "INSERT INTO duplicate_events (event_id, source_file, source_row_num, reason, landed_at) "
                "SELECT %s, %s, %s, CASE WHEN e.source_file = %s THEN 'same_file_repeat' "
                "WHEN e.unit_price_ghs = %s AND e.quantity = %s AND e.event_type = %s THEN 'cross_file_replay' "
                "ELSE 'resent_id_different_payload' END, %s FROM events e WHERE e.event_id = %s "
                "AND NOT (e.source_file = %s AND e.source_row_num = %s) "
                "ON CONFLICT (source_file, source_row_num) DO NOTHING RETURNING source_file",
                (
                    ev.event_id, ev.source_file, ev.source_row_num, ev.source_file,
                    ev.unit_price_ghs, ev.quantity, ev.event_type, ev.landed_at,
                    ev.event_id, ev.source_file, ev.source_row_num,
                ),
            )
            if cur.fetchone() is not None:
                dup_by_file[ev.source_file] += 1
    return ins_by_file, dup_by_file


def _insert_side_logs(cur, quarantined_rows: list[QuarantinedRow], intra_dups: list[tuple]):
    q_by_file: dict[str, int] = collections.Counter()
    for qr in quarantined_rows:
        cur.execute(
            "INSERT INTO quarantine (source_file, source_row_num, reason, raw_payload, landed_at) "
            "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (source_file, source_row_num) DO NOTHING RETURNING source_file",
            (qr.source_file, qr.source_row_num, qr.reason, qr.raw_payload, qr.landed_at),
        )
        if cur.fetchone() is not None:
            q_by_file[qr.source_file] += 1

    intra_by_file: dict[str, int] = collections.Counter()
    for eid, sfile, srow, reason, landed in intra_dups:
        cur.execute(
            "INSERT INTO duplicate_events (event_id, source_file, source_row_num, reason, landed_at) "
            "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (source_file, source_row_num) DO NOTHING RETURNING source_file",
            (eid, sfile, srow, reason, landed),
        )
        if cur.fetchone() is not None:
            intra_by_file[sfile] += 1
    return q_by_file, intra_by_file


def _claim_batch_sentinel(cur, query_id: str, batch_id: int) -> bool:
    """Atomically claim (query_id, batch_id) in processed_batches; return False if already committed."""
    cur.execute(
        "INSERT INTO processed_batches (query_id, batch_id, files_in_batch, input_rows, "
        "inserted_rows, duplicate_rows, quarantined_rows, batch_duration_ms, committed_at) "
        "VALUES (%s, %s, 0, 0, 0, 0, 0, 0, clock_timestamp()) "
        "ON CONFLICT (query_id, batch_id) DO NOTHING RETURNING batch_id",
        (query_id, batch_id),
    )
    return cur.fetchone() is not None


def _record_ingest_logs(
    cur,
    query_id: str,
    batch_id: int,
    committed_at: object,
    file_landed_times: Mapping[str, object],
    valid_rows: list[ValidEvent],
    quarantined_rows: list[QuarantinedRow],
    ins_by_file: dict[str, int],
    intra_by_file: dict[str, int],
    db_dup_by_file: dict[str, int],
    q_by_file: dict[str, int],
) -> None:
    """Write per-file landed-to-committed freshness rows into ingest_log."""
    total_by_file: dict[str, int] = collections.Counter()
    for ev in valid_rows:
        total_by_file[ev.source_file] += 1
    for qr in quarantined_rows:
        total_by_file[qr.source_file] += 1

    for sfile, landed_at in file_landed_times.items():
        f_dup = intra_by_file[sfile] + db_dup_by_file[sfile]
        cur.execute(
            "INSERT INTO ingest_log (source_file, query_id, batch_id, landed_at, committed_at, "
            "freshness_seconds, total_rows, inserted_rows, duplicate_rows, quarantined_rows) "
            "VALUES (%s, %s, %s, %s, %s, EXTRACT(EPOCH FROM (%s - %s::timestamptz)), %s, %s, %s, %s) "
            "ON CONFLICT (source_file) DO NOTHING",
            (
                sfile, query_id, batch_id, landed_at, committed_at, committed_at, landed_at,
                total_by_file[sfile], ins_by_file[sfile], f_dup, q_by_file[sfile],
            ),
        )


def _finalize_processed_batch(
    cur,
    query_id: str,
    batch_id: int,
    file_count: int,
    input_total: int,
    tot_ins: int,
    tot_dup: int,
    tot_qua: int,
    duration_ms: float,
    committed_at: object,
) -> None:
    """Update processed_batches with final batch counts and duration."""
    cur.execute(
        "UPDATE processed_batches SET files_in_batch = %s, input_rows = %s, inserted_rows = %s, "
        "duplicate_rows = %s, quarantined_rows = %s, batch_duration_ms = %s, committed_at = %s "
        "WHERE query_id = %s AND batch_id = %s",
        (file_count, input_total, tot_ins, tot_dup, tot_qua, duration_ms, committed_at, query_id, batch_id),
    )


def commit_microbatch(
    settings: Settings,
    query_id: str,
    batch_id: int,
    valid_rows: list[ValidEvent],
    quarantined_rows: list[QuarantinedRow],
    file_landed_times: Mapping[str, object],
) -> dict[str, float | int | bool]:
    t0 = time.perf_counter()
    input_total = len(valid_rows) + len(quarantined_rows)
    write_mode = os.environ.get("KLOUDKART_WRITE_MODE", "bulk")
    drill_sleep_s = float(os.environ.get("KLOUDKART_DRILL_MIDBATCH_SLEEP_S", "0"))
    candidates, intra_dups = _split_intra_batch_duplicates(valid_rows)

    with connect_db(settings) as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                if not _claim_batch_sentinel(cur, query_id, batch_id):
                    return {
                        "skipped_by_sentinel": True, "input_rows": input_total,
                        "inserted": 0, "duplicates": 0, "quarantined": 0,
                        "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                    }

                q_by_file, intra_by_file = _insert_side_logs(cur, quarantined_rows, intra_dups)
                ins_by_file: dict[str, int] = collections.Counter()
                db_dup_by_file: dict[str, int] = collections.Counter()
                if candidates:
                    writer_fn = _write_candidates_row_loop if write_mode == "row_loop" else _write_candidates_bulk
                    ins_by_file, db_dup_by_file = writer_fn(cur, candidates)

                if drill_sleep_s > 0:
                    time.sleep(drill_sleep_s)

                cur.execute("SELECT clock_timestamp()")
                committed_at = cur.fetchone()[0]
                duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)

                _record_ingest_logs(
                    cur, query_id, batch_id, committed_at, file_landed_times,
                    valid_rows, quarantined_rows, ins_by_file, intra_by_file, db_dup_by_file, q_by_file,
                )
                tot_ins = sum(ins_by_file.values())
                tot_dup = sum(intra_by_file.values()) + sum(db_dup_by_file.values())
                tot_qua = sum(q_by_file.values())
                _finalize_processed_batch(
                    cur, query_id, batch_id, len(file_landed_times), input_total,
                    tot_ins, tot_dup, tot_qua, duration_ms, committed_at,
                )

    return {
        "skipped_by_sentinel": False, "input_rows": input_total,
        "inserted": tot_ins, "duplicates": tot_dup, "quarantined": tot_qua, "duration_ms": duration_ms,
    }
