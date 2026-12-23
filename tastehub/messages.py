"""
Conversion of sales to and from Kafka messages.

A message is a JSON object. Amounts are written as JSON numbers and read back as
exact decimals; times are written with their UTC offset.

The consumer and the Spark job both use `parse_message`, so they accept and refuse
the same messages.
"""

import json
import re
from datetime import datetime
from decimal import Decimal
from uuid import UUID

from tastehub.sales import Transaction, TransactionItem

# One fixed format: what Python accepts beyond it depends on its version
TIMESTAMP_FORMAT = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{6})?[+-]\d\d:\d\d")

# Largest values that the columns of the database can hold
MAX_INTEGER = 2**31 - 1
MAX_AMOUNT = Decimal("99999999.99")


class InvalidMessageError(ValueError):
    """The message does not describe a valid sale."""


def to_message(transaction: Transaction) -> bytes:
    """Convert a sale to a Kafka message."""
    return json.dumps({
        "transaction_id": str(transaction.id),
        "store_id": transaction.store_id,
        "timestamp": transaction.timestamp.isoformat(),
        "total_amount": float(transaction.total_amount),
        "items": [
            {
                "product_id": item.product_id,
                "quantity": item.quantity,
                "amount": float(item.amount),
            }
            for item in transaction.items
        ],
    }).encode("utf-8")


def parse_message(message: bytes | None) -> Transaction:
    """
    Convert a Kafka message to a sale.

    Raises InvalidMessageError when the message cannot be a valid sale.
    """
    if message is None:
        raise InvalidMessageError("empty message")
    try:
        data = json.loads(message, parse_float=Decimal)
    except ValueError as error:
        raise InvalidMessageError(f"not valid JSON: {error}") from error

    try:
        items = [
            TransactionItem(
                _read_integer(item, "product_id"),
                _read_integer(item, "quantity"),
                _read_amount(item, "amount"))
            for item in _read(data, "items", list)
        ]
        transaction = Transaction(
            UUID(_read(data, "transaction_id", str)),
            _read_integer(data, "store_id"),
            _read_timestamp(data, "timestamp"),
            _read_amount(data, "total_amount"),
            items)
    except InvalidMessageError:
        raise
    except ValueError as error:
        raise InvalidMessageError(str(error)) from error

    if not items:
        raise InvalidMessageError("a sale needs at least one item")
    if len({item.product_id for item in items}) != len(items):
        raise InvalidMessageError("a product appears twice")
    if transaction.total_amount != sum(item.amount for item in items):
        raise InvalidMessageError("total_amount is not the sum of the items")
    return transaction


def _read(data: object, field: str, expected_type: type):
    """Read a field of a JSON object and check its type."""
    if not isinstance(data, dict):
        raise InvalidMessageError("a JSON object is expected")
    if field not in data:
        raise InvalidMessageError(f"missing field: {field}")
    value = data[field]
    if not isinstance(value, expected_type) or isinstance(value, bool):
        raise InvalidMessageError(f"wrong type for field: {field}")
    return value


def _read_integer(data: object, field: str) -> int:
    """Read an identifier or a quantity: both start at 1."""
    value = _read(data, field, int)
    if not 1 <= value <= MAX_INTEGER:
        raise InvalidMessageError(f"{field} must be between 1 and {MAX_INTEGER}")
    return value


def _read_amount(data: object, field: str) -> Decimal:
    """Read an amount in euros, with at most two decimals."""
    value = Decimal(_read(data, field, (int, Decimal)))
    if not 0 <= value <= MAX_AMOUNT:
        raise InvalidMessageError(f"{field} must be between 0 and {MAX_AMOUNT}")
    if value.as_tuple().exponent < -2:
        raise InvalidMessageError(f"{field} must have at most two decimals")
    return value.quantize(Decimal("0.01"))


def _read_timestamp(data: object, field: str) -> datetime:
    """Read a time such as 2026-03-02T12:30:00+01:00."""
    value = _read(data, field, str)
    if not TIMESTAMP_FORMAT.fullmatch(value):
        raise InvalidMessageError(f"{field} must look like 2026-03-02T12:30:00+01:00")
    return datetime.fromisoformat(value)
