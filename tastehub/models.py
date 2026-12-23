"""
Database tables.
"""

from datetime import datetime
from decimal import Decimal
from uuid import UUID

from sqlalchemy import DateTime, ForeignKey, Numeric
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    """Base class of all the tables."""


class Product(Base):
    """A product of the catalogue."""
    __tablename__ = "products"

    product_id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(unique=True)
    category: Mapped[str]
    price: Mapped[Decimal] = mapped_column(Numeric(10, 2))
    probability: Mapped[float]


class Store(Base):
    """A point of sale. The population is the one of its city, in thousands."""
    __tablename__ = "stores"

    store_id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(unique=True)
    city: Mapped[str]
    population: Mapped[int]
    latitude: Mapped[float]
    longitude: Mapped[float]


class Transaction(Base):
    """A sale. Its identifier comes from the simulator, not from the database."""
    __tablename__ = "transactions"

    transaction_id: Mapped[UUID] = mapped_column(primary_key=True)
    timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    store_id: Mapped[int] = mapped_column(ForeignKey("stores.store_id"), index=True)
    total_amount: Mapped[Decimal] = mapped_column(Numeric(10, 2))


class Item(Base):
    """One line of a sale. A product appears at most once in a sale."""
    __tablename__ = "items"

    transaction_id: Mapped[UUID] = mapped_column(
        ForeignKey("transactions.transaction_id"), primary_key=True)
    product_id: Mapped[int] = mapped_column(
        ForeignKey("products.product_id"), primary_key=True, index=True)
    quantity: Mapped[int]
    amount: Mapped[Decimal] = mapped_column(Numeric(10, 2))
