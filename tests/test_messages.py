"""
Tests of the conversion of sales to and from Kafka messages.
"""

import json
from datetime import datetime
from decimal import Decimal
from uuid import UUID

import pytest

from tastehub.messages import InvalidMessageError, parse_message, to_message
from tastehub.sales import Transaction, TransactionItem
from tastehub.simulator import TIMEZONE

SALE = Transaction(
    UUID("11111111-1111-4111-8111-111111111111"),
    3,
    datetime(2026, 3, 2, 12, 30, tzinfo=TIMEZONE),
    Decimal("6.10"),
    [TransactionItem(1, 2, Decimal("5.00")), TransactionItem(3, 1, Decimal("1.10"))])


def make_message(**changes):
    """Build the message of a valid sale, with some fields replaced."""
    return json.dumps(json.loads(to_message(SALE)) | changes).encode()


def test_a_sale_is_unchanged_after_a_round_trip():
    assert parse_message(to_message(SALE)) == SALE


def test_amounts_are_read_as_exact_decimals():
    # With floating-point numbers, 0.1 + 0.2 is not equal to 0.3
    items = [
        {"product_id": 1, "quantity": 1, "amount": 0.1},
        {"product_id": 2, "quantity": 1, "amount": 0.2}]
    assert parse_message(make_message(total_amount=0.3, items=items)).total_amount == Decimal("0.3")


@pytest.mark.parametrize("message, reason", [
    (None, "empty message"),
    (b"not json", "not valid JSON"),
    (b"\xff\xfe\xfa", "not valid JSON"),
    (b"[1, 2]", "a JSON object is expected"),
    (b"{}", "missing field"),
    (make_message(transaction_id="abc"), "badly formed"),
    (make_message(transaction_id=12), "wrong type for field: transaction_id"),
    (make_message(store_id="3"), "wrong type for field: store_id"),
    (make_message(store_id=True), "wrong type for field: store_id"),
    (make_message(store_id=2**31), "store_id must be between"),
    (make_message(store_id=0), "store_id must be between"),
    (make_message(timestamp="yesterday"), "timestamp must look like"),
    (make_message(timestamp="2026-03-02T12:30:00"), "timestamp must look like"),
    # A valid time, but not in the single format used by the project
    (make_message(timestamp="2026-03-02T12:30:00Z"), "timestamp must look like"),
    (make_message(timestamp="2026-02-30T12:30:00+01:00"), "day"),
    (make_message(total_amount=7), "not the sum"),
    (make_message(total_amount=-1), "total_amount must be between"),
    (make_message(total_amount=10**8), "total_amount must be between"),
    (make_message(total_amount=6.101), "at most two decimals"),
    (make_message(total_amount=float("nan")), "wrong type for field: total_amount"),
    (make_message(items=[]), "at least one item"),
    (make_message(items=[1]), "a JSON object is expected"),
    (make_message(items=[{"product_id": 1, "quantity": 0, "amount": 6.1}]), "quantity must be"),
    (make_message(items=[{"product_id": 1, "quantity": 1, "amount": 3.05}] * 2), "appears twice"),
])
def test_invalid_messages_are_refused_with_a_reason(message, reason):
    with pytest.raises(InvalidMessageError, match=reason):
        parse_message(message)
