"""
Shared tools of the integration tests.

Each test uses its own database and its own Kafka topics, so the data of the
pipeline is never touched.
"""

import os
import time
from datetime import datetime, timedelta
from decimal import Decimal
from uuid import uuid4

import pytest
from kafka import KafkaAdminClient
from sqlalchemy import create_engine, insert, make_url, select, text

from tastehub import config, models
from tastehub.consumer import create_consumer, process_next_batch
from tastehub.initialize import create_topics, initialize_database
from tastehub.producer import create_producer
from tastehub.sales import Transaction, TransactionItem
from tastehub.simulator import TIMEZONE
from tastehub.storage import create_simulator, save_transactions

NOON = datetime(2026, 3, 2, 12, tzinfo=TIMEZONE)


@pytest.fixture
def engine(monkeypatch):
    """Create an empty database with the catalogue, and drop it after the test."""
    server_url = make_url(os.environ["DATABASE_URL"])
    name = f"test_{uuid4().hex}"
    server = create_engine(server_url, isolation_level="AUTOCOMMIT")
    with server.connect() as connection:
        connection.execute(text(f"CREATE DATABASE {name}"))

    url = server_url.set(database=name)
    monkeypatch.setenv("DATABASE_URL", url.render_as_string(hide_password=False))
    engine = config.create_database_engine()
    initialize_database(engine)
    yield engine

    engine.dispose()
    with server.connect() as connection:
        connection.execute(text(f"DROP DATABASE {name} WITH (FORCE)"))
    server.dispose()


@pytest.fixture
def topics(monkeypatch):
    """Create new Kafka topics, used by the services during the test."""
    suffix = uuid4().hex
    monkeypatch.setattr(config, "TRANSACTIONS_TOPIC", f"transactions_{suffix}")
    monkeypatch.setattr(config, "REJECTED_TOPIC", f"rejected_{suffix}")
    # For the consumer started in a separate process
    monkeypatch.setenv("TRANSACTIONS_TOPIC", config.TRANSACTIONS_TOPIC)
    monkeypatch.setenv("REJECTED_TOPIC", config.REJECTED_TOPIC)

    names = [config.TRANSACTIONS_TOPIC, config.REJECTED_TOPIC]
    admin = KafkaAdminClient(bootstrap_servers=config.KAFKA_BROKER)
    create_topics(admin, names)
    yield
    admin.delete_topics(names)
    admin.close()


@pytest.fixture
def producer(topics):
    producer = create_producer()
    yield producer
    producer.close()


@pytest.fixture
def make_sales(engine):
    """Return a function that generates sales from the catalogue of the database."""
    with engine.connect() as connection:
        simulator = create_simulator(connection, seed=1)

    def generate(count, start=NOON, step=timedelta(0)):
        return [simulator.generate_transaction(start + step * i) for i in range(count)]

    return generate


def get_ids(connection):
    """Return the identifiers of the products by name, and of the stores by city."""
    products = connection.execute(select(models.Product.name, models.Product.product_id))
    stores = connection.execute(select(models.Store.city, models.Store.store_id))
    return dict(products.all()), dict(stores.all())


def store_hand_made_sales(engine):
    """Store the four sales described in test_indicators.py."""
    coffee, espresso, water = "Regular Coffee", "Espresso", "Mineral Water (500ml bottle)"
    sales = [
        ((2, 8, 15), "Liège", [(coffee, 2, "5.00"), (water, 1, "2.50")]),
        ((2, 8, 45), "Brussels", [(espresso, 1, "2.00")]),
        ((3, 0, 30), "Liège", [(coffee, 1, "2.50"), (espresso, 1, "2.00")]),
        ((4, 23, 59), "Brussels", [(water, 4, "10.00")]),
    ]
    with engine.begin() as connection:
        product_ids, store_ids = get_ids(connection)
        save_transactions(connection, [
            Transaction(
                uuid4(), store_ids[city], datetime(2026, 3, *moment, tzinfo=TIMEZONE),
                sum(Decimal(amount) for _, _, amount in items),
                [TransactionItem(product_ids[name], quantity, Decimal(amount))
                 for name, quantity, amount in items])
            for moment, city, items in sales
        ])


def store_live_totals(engine):
    """Store Spark totals for Thursday 5 March at noon, and for the evening before."""
    evening, noon, later = (
        datetime(2026, 3, 4, 20, 50, tzinfo=TIMEZONE),
        datetime(2026, 3, 5, 12, tzinfo=TIMEZONE),
        datetime(2026, 3, 5, 12, 20, tzinfo=TIMEZONE))
    with engine.begin() as connection:
        product_ids, store_ids = get_ids(connection)
        connection.execute(insert(models.StoreTotal), [
            {"window_start": start, "store_id": store_ids[city],
             "number_of_sales": count, "amount": Decimal(amount)}
            for start, city, count, amount in [
                (evening, "Liège", 9, "99.00"),
                (noon, "Liège", 3, "20.00"),
                (noon, "Brussels", 2, "10.00"),
                (later, "Liège", 1, "6.00"),
            ]
        ])
        connection.execute(insert(models.ProductTotal), [
            {"window_start": start, "product_id": product_ids[name],
             "quantity": quantity, "amount": Decimal(amount)}
            for start, name, quantity, amount in [
                (evening, "Espresso", 49, "99.00"),
                (noon, "Regular Coffee", 12, "30.00"),
                (later, "Espresso", 3, "6.00"),
            ]
        ])


def publish(producer, messages):
    """Send raw messages to the topic of the sales."""
    for message in messages:
        # The Kafka client only accepts an empty message if it has a key
        producer.send(config.TRANSACTIONS_TOPIC, message, key=b"test")
    producer.flush()


def consume_all(engine, producer, expected_count):
    """Run a new consumer until it has read the expected number of messages."""
    consumer = create_consumer()
    try:
        count, deadline = 0, time.monotonic() + 30
        while count < expected_count:
            assert time.monotonic() < deadline, f"only {count} messages read"
            count += process_next_batch(consumer, producer, engine)
        # Nothing more must be waiting
        assert process_next_batch(consumer, producer, engine) == 0
        assert count == expected_count
    finally:
        consumer.close()
