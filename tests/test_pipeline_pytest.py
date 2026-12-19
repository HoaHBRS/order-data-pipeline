"""Einfache pytest-Tests für pipeline.py.

Ergänzen test_pipeline.py: kleine, einzeln lesbare Tests pro Regel
und pro Konzept (Validierung, Watermark, UPSERT, Replay-Fenster).
"""

from datetime import datetime

import pytest

from pipeline import (
    DATA_DIR,
    check_duplicate_order_ids,
    extract_orders,
    filter_new_orders,
    filter_replay_rows,
    load_orders,
    run_order_pipeline,
    validate_order,
)


def make_row(**overrides):
    row = {
        "order_id": "ORD-1",
        "customer_id": "CUST-1",
        "status": "PAID",
        "amount_cents": "100",
        "updated_at": "2026-08-01T10:00:00",
    }
    row.update(overrides)
    return row


# Validierung


def test_valid_row_is_converted_to_types():
    validated = validate_order(make_row())

    assert validated["amount_cents"] == 100
    assert validated["updated_at"] == datetime(2026, 8, 1, 10, 0)


@pytest.mark.parametrize(
    "overrides, expected_message",
    [
        ({"customer_id": ""}, "missing customer_id"),
        ({"status": "UNKNOWN"}, "invalid status"),
        ({"amount_cents": "abc"}, "invalid amount"),
        ({"amount_cents": "-5"}, "negative amount"),
        ({"updated_at": "not-a-date"}, "invalid updated_at"),
    ],
)
def test_invalid_rows_are_rejected(overrides, expected_message):
    with pytest.raises(ValueError, match=expected_message):
        validate_order(make_row(**overrides))


def test_amount_zero_is_allowed():
    assert validate_order(make_row(amount_cents="0"))["amount_cents"] == 0


def test_status_is_case_sensitive():
    # Dokumentiert das aktuelle Verhalten: "paid" wird abgelehnt.
    with pytest.raises(ValueError, match="invalid status"):
        validate_order(make_row(status="paid"))


def test_duplicate_order_ids_stop_the_batch():
    rows = [validate_order(make_row()), validate_order(make_row())]

    with pytest.raises(RuntimeError, match="Duplicate order IDs"):
        check_duplicate_order_ids(rows)


def test_unexpected_csv_columns_raise(tmp_path):
    csv_file = tmp_path / "wrong.csv"
    csv_file.write_text("order_id,customer\nORD-1,CUST-1\n", encoding="utf-8")

    with pytest.raises(ValueError, match="Unexpected CSV columns"):
        extract_orders(csv_file)


# Watermark


def test_without_watermark_all_rows_are_new():
    rows = [validate_order(make_row())]

    assert filter_new_orders(rows, None) == rows


def test_watermark_uses_strictly_greater():
    # Dokumentiert die bekannte Grenze: gleicher Zeitstempel wird übersprungen.
    rows = [
        validate_order(make_row(order_id="A", updated_at="2026-08-01T10:00:00")),
        validate_order(make_row(order_id="B", updated_at="2026-08-01T10:00:01")),
    ]

    new_rows = filter_new_orders(rows, "2026-08-01T10:00:00")

    assert [row["order_id"] for row in new_rows] == ["B"]


# UPSERT


def test_upsert_ignores_older_version(connection):
    newer = validate_order(make_row(status="SHIPPED", updated_at="2026-08-02T10:00:00"))
    older = validate_order(make_row(status="PAID", updated_at="2026-08-01T10:00:00"))

    with connection:
        assert load_orders(connection, [newer]) == 1
        assert load_orders(connection, [older]) == 0

    status = connection.execute(
        "SELECT status FROM orders WHERE order_id = 'ORD-1'"
    ).fetchone()[0]
    assert status == "SHIPPED"


def test_upsert_applies_newer_version(connection):
    older = validate_order(make_row(status="PAID", updated_at="2026-08-01T10:00:00"))
    newer = validate_order(make_row(status="SHIPPED", updated_at="2026-08-02T10:00:00"))

    with connection:
        load_orders(connection, [older])
        assert load_orders(connection, [newer]) == 1

    status = connection.execute(
        "SELECT status FROM orders WHERE order_id = 'ORD-1'"
    ).fetchone()[0]
    assert status == "SHIPPED"


# Replay-Fenster


def test_replay_window_is_half_open():
    rows = [
        make_row(order_id="START", updated_at="2026-08-01T09:00:00"),
        make_row(order_id="INSIDE", updated_at="2026-08-01T09:30:00"),
        make_row(order_id="END", updated_at="2026-08-01T10:00:00"),
    ]

    selected = filter_replay_rows(rows, "2026-08-01T09:00:00", "2026-08-01T10:00:00")

    assert [row["order_id"] for row in selected] == ["START", "INSIDE"]


# Ende-zu-Ende mit den echten Testdateien


def test_late_row_from_day_two_is_skipped(connection):
    run_order_pipeline(connection, DATA_DIR / "orders_2026-08-01.csv")
    run_order_pipeline(connection, DATA_DIR / "orders_2026-08-02.csv")

    status = connection.execute(
        "SELECT status FROM orders WHERE order_id = 'ORD-1001'"
    ).fetchone()[0]
    assert status == "PAID"
