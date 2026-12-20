#!/usr/bin/env python3
"""Unit tests for Kloud Kart feed parsing, validation, and cart-conversion rules.

Purpose:
  Verifies every data defect (H4-H14), decoy spelling/format normalization, lateness
  flagging, and the cart-to-purchase promotion drop detector against deterministic inputs.
Run via:
  `PYTHONPATH=jobs python -m unittest discover -s tests -v`
"""
from __future__ import annotations

import datetime as dt
from decimal import Decimal
import unittest


from cart_drop_alert import CategoryFunnelRow, evaluate_cart_conversion
from feed_schema import QuarantinedRow, ValidEvent, is_header_fields, validate_fields

LANDED = dt.datetime(2026, 12, 18, 12, 30, 0, tzinfo=dt.timezone.utc)


def _base_row(**overrides) -> list[str | None]:
    cols = {
        "event_id": "e-0123456789abc",
        "event_time": "2026-12-18 12:29:50",
        "session_id": "s-abcdef1234",
        "customer_id": "c-102030",
        "product_id": "9001",
        "category": "Phones and Accessories",
        "event_type": "purchase",
        "quantity": "2",
        "unit_price": "150.50",
        "currency": "GHS",
        "device": "android",
        "city": "Accra",
        "ab_variant": None,
        "_extra_col": None,
    }
    cols.update(overrides)
    return list(cols.values())


class FeedSchemaTests(unittest.TestCase):
    def test_header_detection_preserves_headerless_data_rows(self) -> None:
        self.assertTrue(is_header_fields(["event_id", "event_time", "session_id"]))
        self.assertFalse(is_header_fields(_base_row()))

    def test_four_valid_timestamp_formats_and_decoy_spellings(self) -> None:
        cases = [
            ("2026-12-18 12:29:45", "phones & accessories", "PAGE_VIEW", "view"),
            ("2026-12-18T12:29:45+00:00", "Groceries ", "AddToCart", "add_to_cart"),
            (str(int(dt.datetime(2026, 12, 18, 12, 29, 45, tzinfo=dt.timezone.utc).timestamp() * 1000)), "fashion", "checkout", "purchase"),
            ("18/12/2026 12:29", "PHONES AND ACCESSORIES", "cart_add", "add_to_cart"),
        ]
        for ts_str, raw_cat, raw_et, expected_et in cases:
            for guest_cid in ("", None):
                res = validate_fields(
                    _base_row(event_time=ts_str, category=raw_cat, event_type=raw_et, customer_id=guest_cid),
                    source_file="events_000001.csv",
                    source_row_num=1,
                    landed_at=LANDED,
                    late_threshold_seconds=1500,
                )
                self.assertIsInstance(res, ValidEvent)
                self.assertEqual(res.event_type, expected_et)
                self.assertIsNone(res.customer_id)  # blank/None guest customer_id allowed

    def test_ghp_pesewas_converted_to_ghs(self) -> None:
        res = validate_fields(
            _base_row(unit_price="24599", currency="GHp", ab_variant="B", city="Accra, Greater Accra"),
            source_file="events_000002.csv",
            source_row_num=5,
            landed_at=LANDED,
            late_threshold_seconds=1500,
        )
        self.assertIsInstance(res, ValidEvent)
        self.assertEqual(res.unit_price_ghs, Decimal("245.99"))
        self.assertEqual(res.ab_variant, "B")
        self.assertEqual(res.city, "Accra, Greater Accra")

    def test_malformed_rows_quarantined_with_specific_reasons(self) -> None:
        bad_cases: list[tuple[list[str | None], str]] = [
            (_base_row()[:10], "truncated_row"),
            (_base_row(city=None), "truncated_row"),
            ([*(_base_row()[:13]), "extra_col"], "too_many_columns"),
            (_base_row(event_time="2026-13-45 99:99:99"), "bad_event_time"),
            (_base_row(event_time=""), "bad_event_time"),
            (_base_row(event_id="bad"), "bad_event_id"),
            (_base_row(session_id=""), "blank_session_id"),
            (_base_row(product_id=""), "missing_product_id"),
            (_base_row(product_id="54321"), "unknown_product_id"),
            (_base_row(product_id="99999"), "unknown_product_id"),
            (_base_row(quantity="abc"), "unparseable_quantity"),
            (_base_row(quantity="0"), "non_positive_quantity"),
            (_base_row(quantity="-2"), "non_positive_quantity"),
            (_base_row(unit_price="GHS 240.00"), "bad_price_string"),
            (_base_row(unit_price="1,240.00"), "bad_price_string"),
            (_base_row(unit_price="N/A"), "bad_price_string"),
            (_base_row(unit_price="0.00"), "non_positive_price"),
            (_base_row(currency="USD"), "unknown_currency"),
            (_base_row(category="furniture"), "unknown_category"),
            (_base_row(event_type="refund"), "unknown_event_type"),
            (_base_row(device=""), "missing_device_or_city"),
        ]
        for row_fields, expected_reason in bad_cases:
            res = validate_fields(
                row_fields,
                source_file="events_bad.csv",
                source_row_num=3,
                landed_at=LANDED,
                late_threshold_seconds=1500,
            )
            self.assertIsInstance(res, QuarantinedRow)
            self.assertEqual(res.reason, expected_reason)

    def test_late_beyond_theta_flag(self) -> None:
        res = validate_fields(
            _base_row(event_time="2026-12-18 09:00:00"),
            source_file="events_late.csv",
            source_row_num=2,
            landed_at=LANDED,
            late_threshold_seconds=1500,
        )
        self.assertIsInstance(res, ValidEvent)
        self.assertTrue(res.is_late_beyond_theta)
        self.assertGreater(res.lateness_seconds, 1500)


class CartDropAlertTests(unittest.TestCase):
    def test_detects_flash_sale_cart_abandonment_and_ignores_healthy_categories(self) -> None:
        rows = [
            CategoryFunnelRow(
                category="Phones and Accessories",
                recent_views=300,
                recent_carts=60,
                recent_purchases=6,   # 10% live vs 40% baseline -> 0.25x (< 0.65 threshold)
                baseline_carts=200,
                baseline_purchases=80,
                avg_order_value_ghs=850.0,
            ),
            CategoryFunnelRow(
                category="Fashion",
                recent_views=200,
                recent_carts=40,
                recent_purchases=17,  # 42.5% live vs 40% baseline -> healthy
                baseline_carts=100,
                baseline_purchases=40,
                avg_order_value_ghs=220.0,
            ),
        ]
        out = {r["category"]: r for r in evaluate_cart_conversion(rows, min_carts=15, drop_ratio_threshold=0.65)}
        self.assertTrue(out["Phones and Accessories"]["cart_abandonment_alert"])
        self.assertAlmostEqual(out["Phones and Accessories"]["estimated_missed_orders_in_window"], 18.0, places=1)
        self.assertAlmostEqual(out["Phones and Accessories"]["estimated_revenue_at_risk_ghs"], 15300.0, places=2)
        self.assertFalse(out["Fashion"]["cart_abandonment_alert"])


if __name__ == "__main__":
    unittest.main()
