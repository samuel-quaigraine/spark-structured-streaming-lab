#!/usr/bin/env python3
"""Explicit feed schema and deterministic row parser/validator for Kloud Kart events.

Purpose:
  Enforces Hard Rule 7 (explicit schema, zero schema inference) and Hard Rule 4
  (malformed rows quarantined with an explicit reason, never silently dropped or allowed
  to crash the streaming query). Shared identically between folder and Kafka modes.
Inputs:
  Raw CSV fields (12 standard columns + optional 13th `ab_variant` + overflow sentinel)
  plus `source_file`, `source_row_num`, `landed_at`, and `late_threshold_seconds`.
Outputs:
  `ValidEvent` or `QuarantinedRow` dataclass instances.
Edge cases handled:
  H4 missing header (header detected per row, never via header=true), H6 13th column,
  H7 truncated rows (<12 fields), quoted commas in city, 4 valid timestamp formats +
  malformed dates (H14), GHp pesewas ÷100 (H9), corrupted price strings including
  hardcoded 'GHS 240.00'/'1,240.00' placeholders (H10), non-positive quantities (H11),
  missing/out-of-catalogue product IDs (H12), blank session IDs (H13), guest blank
  customer IDs (allowed decoy), and 17 event-type / 9 category spelling variants.
"""
from __future__ import annotations

import csv
import dataclasses
import datetime as dt
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import re

CANONICAL_CATEGORIES: dict[str, str] = {
    "phones and accessories": "Phones and Accessories",
    "phones & accessories": "Phones and Accessories",
    "appliances": "Appliances",
    "fashion": "Fashion",
    "groceries": "Groceries",
}

CANONICAL_EVENT_TYPES: dict[str, str] = {
    "view": "view",
    "page_view": "view",
    "product_view": "view",
    "add_to_cart": "add_to_cart",
    "cart_add": "add_to_cart",
    "addtocart": "add_to_cart",
    "purchase": "purchase",
    "checkout": "purchase",
}

VALID_PRODUCT_IDS: frozenset[int] = frozenset(range(9001, 9027))
EVENT_ID_RE = re.compile(r"^e-[0-9a-f]{13}$")
STRICT_PRICE_RE = re.compile(r"^\d+(?:\.\d+)?$")
EPOCH_MS_RE = re.compile(r"^\d{12,14}$")

CSV_COLUMN_NAMES: tuple[str, ...] = (
    "event_id",
    "event_time",
    "session_id",
    "customer_id",
    "product_id",
    "category",
    "event_type",
    "quantity",
    "unit_price",
    "currency",
    "device",
    "city",
    "ab_variant",
    "_extra_col",
)


def spark_raw_csv_schema():
    """Return explicit Spark StructType for folder CSV source (no schema inference)."""
    from pyspark.sql.types import StringType, StructField, StructType  # type: ignore[import-not-found]

    return StructType([StructField(col_name, StringType(), True) for col_name in CSV_COLUMN_NAMES])


@dataclasses.dataclass(frozen=True)
class ValidEvent:
    event_id: str
    event_time: dt.datetime
    event_minute: dt.datetime
    session_id: str
    customer_id: str | None
    product_id: int
    category: str
    event_type: str
    quantity: int
    unit_price_ghs: Decimal
    raw_currency: str
    device: str
    city: str
    ab_variant: str | None
    source_file: str
    source_row_num: int
    landed_at: dt.datetime
    lateness_seconds: float
    is_late_beyond_theta: bool

    def payload_signature(self) -> tuple:
        """Normalized business fields used to distinguish exact replay vs altered resend (H2)."""
        return (
            self.event_time,
            self.session_id,
            self.customer_id,
            self.product_id,
            self.category,
            self.event_type,
            self.quantity,
            self.unit_price_ghs,
            self.device,
            self.city,
        )


@dataclasses.dataclass(frozen=True)
class QuarantinedRow:
    source_file: str
    source_row_num: int
    reason: str
    raw_payload: str
    landed_at: dt.datetime


def is_header_fields(fields: list[str | None] | tuple[str | None, ...]) -> bool:
    return bool(fields) and (fields[0] or "").strip() == "event_id" and len(fields) >= 2 and (fields[1] or "").strip() == "event_time"


def parse_event_timestamp(raw: str) -> dt.datetime | None:
    s = raw.strip()
    if not s:
        return None
    if EPOCH_MS_RE.fullmatch(s):
        try:
            return dt.datetime.fromtimestamp(int(s) / 1000.0, tz=dt.timezone.utc)
        except (ValueError, OSError, OverflowError):
            return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S+00:00", "%d/%m/%Y %H:%M"):
        try:
            return dt.datetime.strptime(s, fmt).replace(tzinfo=dt.timezone.utc)
        except ValueError:
            continue
    return None


def parse_csv_line(raw_line: str) -> list[str]:
    return next(csv.reader([raw_line]), [])


def validate_fields(
    fields: list[str | None] | tuple[str | None, ...],
    source_file: str,
    source_row_num: int,
    landed_at: dt.datetime,
    late_threshold_seconds: int,
    raw_payload: str | None = None,
) -> ValidEvent | QuarantinedRow:
    """Validate one non-header CSV record into ValidEvent or QuarantinedRow."""
    if landed_at.tzinfo is None:
        landed_at = landed_at.replace(tzinfo=dt.timezone.utc)

    payload_text = raw_payload if raw_payload is not None else ",".join("" if f is None else str(f) for f in fields if f is not None)

    # Check column count: in Spark CSV PERMISSIVE mode, empty unquoted tokens (like blank
    # guest `customer_id`) arrive as None, whereas column 11 (`city`, the 12th field) is
    # populated on every complete 12/13-column row and None on every truncated row (<12 cols).
    if len(fields) < 12 or fields[11] is None:
        return QuarantinedRow(source_file, source_row_num, "truncated_row", payload_text, landed_at)
    if len(fields) >= 14 and fields[13] is not None:
        return QuarantinedRow(source_file, source_row_num, "too_many_columns", payload_text, landed_at)

    eid = (fields[0] or "").strip()
    etime_raw = (fields[1] or "").strip()
    sid = (fields[2] or "").strip()
    cid_raw = (fields[3] or "").strip()
    pid_raw = (fields[4] or "").strip()
    cat_raw = fields[5] or ""
    etype_raw = fields[6] or ""
    qty_raw = (fields[7] or "").strip()
    price_raw = (fields[8] or "").strip()
    curr_raw = (fields[9] or "").strip()
    dev_raw = (fields[10] or "").strip()
    city_raw = (fields[11] or "").strip()
    ab_raw = (fields[12] or "").strip() if len(fields) >= 13 and fields[12] is not None else ""

    ev_time = parse_event_timestamp(etime_raw)
    if ev_time is None:
        return QuarantinedRow(source_file, source_row_num, "bad_event_time", payload_text, landed_at)
    if not EVENT_ID_RE.fullmatch(eid):
        return QuarantinedRow(source_file, source_row_num, "bad_event_id", payload_text, landed_at)
    if not sid:
        return QuarantinedRow(source_file, source_row_num, "blank_session_id", payload_text, landed_at)
    if not pid_raw:
        return QuarantinedRow(source_file, source_row_num, "missing_product_id", payload_text, landed_at)
    if not pid_raw.isdigit() or int(pid_raw) not in VALID_PRODUCT_IDS:
        return QuarantinedRow(source_file, source_row_num, "unknown_product_id", payload_text, landed_at)

    try:
        qty = int(qty_raw)
    except ValueError:
        return QuarantinedRow(source_file, source_row_num, "unparseable_quantity", payload_text, landed_at)
    if qty <= 0:
        return QuarantinedRow(source_file, source_row_num, "non_positive_quantity", payload_text, landed_at)

    if not STRICT_PRICE_RE.fullmatch(price_raw):
        return QuarantinedRow(source_file, source_row_num, "bad_price_string", payload_text, landed_at)
    try:
        raw_dec = Decimal(price_raw)
    except InvalidOperation:
        return QuarantinedRow(source_file, source_row_num, "bad_price_string", payload_text, landed_at)
    if raw_dec <= 0:
        return QuarantinedRow(source_file, source_row_num, "non_positive_price", payload_text, landed_at)

    if curr_raw not in ("GHS", "GHp"):
        return QuarantinedRow(source_file, source_row_num, "unknown_currency", payload_text, landed_at)
    unit_ghs = (
        (raw_dec / Decimal(100)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        if curr_raw == "GHp"
        else raw_dec.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    )

    cat_norm = CANONICAL_CATEGORIES.get(cat_raw.strip().lower())
    if cat_norm is None:
        return QuarantinedRow(source_file, source_row_num, "unknown_category", payload_text, landed_at)
    et_norm = CANONICAL_EVENT_TYPES.get(etype_raw.strip().lower())
    if et_norm is None:
        return QuarantinedRow(source_file, source_row_num, "unknown_event_type", payload_text, landed_at)
    if not dev_raw or not city_raw:
        return QuarantinedRow(source_file, source_row_num, "missing_device_or_city", payload_text, landed_at)

    lateness_s = (landed_at - ev_time).total_seconds()
    ev_minute = ev_time.replace(second=0, microsecond=0)
    return ValidEvent(
        event_id=eid,
        event_time=ev_time,
        event_minute=ev_minute,
        session_id=sid,
        customer_id=cid_raw or None,
        product_id=int(pid_raw),
        category=cat_norm,
        event_type=et_norm,
        quantity=qty,
        unit_price_ghs=unit_ghs,
        raw_currency=curr_raw,
        device=dev_raw,
        city=city_raw,
        ab_variant=ab_raw or None,
        source_file=source_file,
        source_row_num=source_row_num,
        landed_at=landed_at,
        lateness_seconds=lateness_s,
        is_late_beyond_theta=lateness_s > late_threshold_seconds,
    )
