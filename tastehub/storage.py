"""
Access to the PostgreSQL tables.
"""

from sqlalchemy import Connection, select
from sqlalchemy.dialects.postgresql import insert

from tastehub import models
from tastehub.sales import Product, Store, Transaction
from tastehub.simulator import TransactionSimulator


def save_transactions(connection: Connection, transactions: list[Transaction]) -> int:
    """
    Store sales and return the number of new ones.

    A sale whose identifier is already known is ignored, so saving the same
    sales again changes nothing.
    """
    # A batch can hold the same sale twice: only the first one is kept
    unique = {}
    for transaction in transactions:
        unique.setdefault(transaction.id, transaction)
    if not unique:
        return 0

    new_ids = connection.scalars(
        insert(models.Transaction)
        .on_conflict_do_nothing()
        .returning(models.Transaction.transaction_id),
        [
            {
                "transaction_id": transaction.id,
                "timestamp": transaction.timestamp,
                "store_id": transaction.store_id,
                "total_amount": transaction.total_amount,
            }
            for transaction in unique.values()
        ]).all()

    if new_ids:
        connection.execute(insert(models.Item), [
            {
                "transaction_id": transaction_id,
                "product_id": item.product_id,
                "quantity": item.quantity,
                "amount": item.amount,
            }
            for transaction_id in new_ids
            for item in unique[transaction_id].items
        ])
    return len(new_ids)


def create_simulator(connection: Connection, seed: int | None = None) -> TransactionSimulator:
    """Create a simulator from the products and stores of the database."""
    products = connection.execute(
        select(models.Product.__table__).order_by(models.Product.product_id)).all()
    stores = connection.execute(
        select(models.Store.__table__).order_by(models.Store.store_id)).all()
    return TransactionSimulator(
        [Product(row.product_id, row.name, row.price, row.category) for row in products],
        [Store(row.store_id, row.name, row.city) for row in stores],
        # Large cities sell more
        store_probabilities=[row.population for row in stores],
        product_probabilities=[row.probability for row in products],
        seed=seed)
