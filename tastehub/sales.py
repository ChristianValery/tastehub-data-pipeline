"""
The objects exchanged between the simulator, Kafka and the database.
"""

from datetime import datetime
from decimal import Decimal
from typing import NamedTuple
from uuid import UUID


class Product(NamedTuple):
    """A product of the catalogue, with its unit price in euros."""
    id: int
    name: str
    price: Decimal
    category: str


class Store(NamedTuple):
    """A point of sale."""
    id: int
    name: str
    city: str


class TransactionItem(NamedTuple):
    """One line of a sale: a product, its quantity and the amount in euros."""
    product_id: int
    quantity: int
    amount: Decimal


class Transaction(NamedTuple):
    """
    A sale. Its total amount is the sum of the amounts of its items.

    The identifier is given when the sale is created, before it reaches Kafka:
    this is how a message received twice is recognized.
    """
    id: UUID
    store_id: int
    timestamp: datetime
    total_amount: Decimal
    items: list[TransactionItem]
