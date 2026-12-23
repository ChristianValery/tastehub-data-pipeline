"""
Conversion of sales to and from Kafka messages.

A message is a JSON object. Amounts are written as JSON numbers and read back as
exact decimals; times are written with their UTC offset.
"""

import json
from datetime import datetime
from decimal import Decimal
from uuid import UUID

from tastehub.sales import Transaction, TransactionItem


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
            datetime.fromisoformat(_read(data, "timestamp", str)),
            _read_amount(data, "total_amount"),
            items)
    except InvalidMessageError:
        raise
    except ValueError as error:
        raise InvalidMessageError(str(error)) from error

    if transaction.timestamp.tzinfo is None:
        raise InvalidMessageError("timestamp has no UTC offset")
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
    if value < 1:
        raise InvalidMessageError(f"{field} must be at least 1")
    return value


def _read_amount(data: object, field: str) -> Decimal:
    """Read an amount in euros, with at most two decimals."""
    value = Decimal(_read(data, field, (int, Decimal)))
    if value < 0 or value.as_tuple().exponent < -2:
        raise InvalidMessageError(f"{field} must be positive, with at most two decimals")
    return value
