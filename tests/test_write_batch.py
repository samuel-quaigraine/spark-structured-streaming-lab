"""Unit tests for write_batch duplicate-safety using a stateful in-memory stub cursor."""
from __future__ import annotations

import datetime as dt
import unittest
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path
from typing import Any
from unittest import mock

import write_batch
from config import Settings
from feed_schema import ValidEvent


class _StubCopy:
    """In-memory COPY FROM STDIN target feeding staging_events."""

    def __init__(self, db: "_StubDatabase") -> None:
        self.db = db

    def __enter__(self) -> "_StubCopy":
        return self

    def __exit__(self, *_exc) -> None:
        return None

    def write_row(self, row: tuple) -> None:
        self.db.staging.append(row)


class _StubDatabase:
    """Stateful in-memory stand-in for PostgreSQL processed_batches, events, scoreboard, and duplicates."""

    def __init__(self) -> None:
        self.processed_batches: set[tuple[str, int]] = set()
        self.events: dict[str, tuple] = {}
        self.scoreboard: dict[tuple[dt.datetime, str, str], list] = {}
        self.duplicates: set[tuple[str, int]] = set()
        self.ingest_log: set[str] = set()
        self.staging: list[tuple] = []


class _StubCursor:
    """Minimal cursor implementing write_batch's SQL statements against _StubDatabase."""

    def __init__(self, db: _StubDatabase) -> None:
        self.db = db
        self._rows: list[tuple] = []

    def __enter__(self) -> "_StubCursor":
        return self

    def __exit__(self, *_exc) -> None:
        return None

    def copy(self, _sql: str) -> _StubCopy:
        return _StubCopy(self.db)

    def fetchone(self):
        return self._rows.pop(0) if self._rows else None

    def fetchall(self) -> list[tuple]:
        rows = list(self._rows)
        self._rows.clear()
        return rows

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        self._rows = []
        if "INSERT INTO processed_batches" in sql:
            key = (params[0], params[1])
            if key not in self.db.processed_batches:
                self.db.processed_batches.add(key)
                self._rows = [(params[1],)]
        elif "CREATE TEMP TABLE staging_events" in sql:
            self.db.staging.clear()
        elif "WITH inserted AS" in sql:
            self._apply_bulk_insert_and_scoreboard()
        elif "INSERT INTO duplicate_events" in sql and "FROM staging_events" in sql:
            for row in self.db.staging:
                eid, sfile, srow = row[0], row[14], row[15]
                if eid in self.db.events and self.db.events[eid][14:16] != (sfile, srow):
                    if (sfile, srow) not in self.db.duplicates:
                        self.db.duplicates.add((sfile, srow))
                        self._rows.append((sfile,))
        elif "SELECT clock_timestamp()" in sql:
            self._rows = [(dt.datetime(2026, 12, 20, 7, 0, 0, tzinfo=dt.timezone.utc),)]
        elif "INSERT INTO ingest_log" in sql:
            self.db.ingest_log.add(params[0])

    def _apply_bulk_insert_and_scoreboard(self) -> None:
        inserted_rows: list[tuple] = []
        for row in self.db.staging:
            eid, _et, ev_min, _sid, _cid, _pid, cat, etype, qty, price = row[:10]
            late = row[18]
            sfile = row[14]
            if eid not in self.db.events:
                self.db.events[eid] = row
                inserted_rows.append((eid, sfile))
                sb_key = (ev_min, cat, etype)
                if sb_key not in self.db.scoreboard:
                    self.db.scoreboard[sb_key] = [0, Decimal("0.00"), 0]
                self.db.scoreboard[sb_key][0] += 1
                if etype == "purchase":
                    self.db.scoreboard[sb_key][1] += qty * price
                self.db.scoreboard[sb_key][2] += 1 if late else 0
        self._rows = inserted_rows


class _StubConn:
    """Minimal connection wrapper providing transaction() and cursor()."""

    def __init__(self, db: _StubDatabase) -> None:
        self.db = db

    def __enter__(self) -> "_StubConn":
        return self

    def __exit__(self, *_exc) -> None:
        return None

    @contextmanager
    def transaction(self):
        yield

    def cursor(self) -> _StubCursor:
        return _StubCursor(self.db)


def _sample_event(event_id: str, source_file: str, row_num: int) -> ValidEvent:
    ts = dt.datetime(2026, 12, 18, 12, 0, 15, tzinfo=dt.timezone.utc)
    return ValidEvent(
        event_id=event_id,
        event_time=ts,
        event_minute=ts.replace(second=0, microsecond=0),
        session_id="sess_1",
        customer_id="cust_1",
        product_id=9001,
        category="phones",
        event_type="purchase",
        quantity=2,
        unit_price_ghs=Decimal("100.00"),
        raw_currency="GHS",
        device="mobile",
        city="Accra",
        ab_variant=None,
        source_file=source_file,
        source_row_num=row_num,
        landed_at=ts + dt.timedelta(seconds=5),
        lateness_seconds=5.0,
        is_late_beyond_theta=False,
    )


def _test_settings() -> Settings:
    return Settings(
        pg_host="localhost",
        pg_port=5432,
        pg_database="kloudkart",
        pg_user="kloudkart",
        pg_password="stub-not-used",
        landing_dir=Path("."),
        checkpoint_dir=Path("."),
        kafka_bootstrap="localhost:9092",
        kafka_topic="shopper-events",
        query_id="v1",
        shuffle_partitions=4,
        late_threshold_seconds=1500,
        max_files_per_trigger=200,
        clean_source="off",
        archive_dir=Path("."),
        mailpit_host="localhost",
        mailpit_smtp_port=1025,
        log_file=Path("logs/test.log"),
    )


class WriteBatchDuplicateSafetyTests(unittest.TestCase):
    """Prove both batch-sentinel and event_id idempotence using _StubCursor."""

    def test_same_query_batch_twice_increments_scoreboard_once(self) -> None:
        db = _StubDatabase()
        ev = _sample_event("evt-1", "f1.csv", 1)
        landed = {"f1.csv": ev.landed_at}
        with mock.patch.object(write_batch, "connect_db", return_value=_StubConn(db)):
            first = write_batch.commit_microbatch(_test_settings(), "q1", 0, [ev], [], landed)
            second = write_batch.commit_microbatch(_test_settings(), "q1", 0, [ev], [], landed)

        self.assertFalse(first["skipped_by_sentinel"])
        self.assertEqual(first["inserted"], 1)
        self.assertTrue(second["skipped_by_sentinel"])
        self.assertEqual(second["inserted"], 0)
        sb_key = (ev.event_minute, "phones", "purchase")
        self.assertEqual(db.scoreboard[sb_key][0], 1)
        self.assertEqual(db.scoreboard[sb_key][1], Decimal("200.00"))

    def test_replayed_event_ids_under_new_query_insert_zero_and_increment_zero(self) -> None:
        db = _StubDatabase()
        ev1 = _sample_event("evt-1", "f1.csv", 1)
        ev2 = _sample_event("evt-2", "f1.csv", 2)
        with mock.patch.object(write_batch, "connect_db", return_value=_StubConn(db)):
            first = write_batch.commit_microbatch(
                _test_settings(), "q1", 0, [ev1, ev2], [], {"f1.csv": ev1.landed_at},
            )
            replay = write_batch.commit_microbatch(
                _test_settings(),
                "q2",
                0,
                [_sample_event("evt-1", "f1_replay.csv", 1), _sample_event("evt-2", "f1_replay.csv", 2)],
                [],
                {"f1_replay.csv": ev1.landed_at},
            )

        self.assertEqual(first["inserted"], 2)
        self.assertFalse(replay["skipped_by_sentinel"])
        self.assertEqual(replay["inserted"], 0)
        self.assertEqual(replay["duplicates"], 2)
        sb_key = (ev1.event_minute, "phones", "purchase")
        self.assertEqual(db.scoreboard[sb_key][0], 2)
        self.assertEqual(db.scoreboard[sb_key][1], Decimal("400.00"))


if __name__ == "__main__":
    unittest.main()
