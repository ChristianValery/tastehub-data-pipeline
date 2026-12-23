"""
Tests of the path from Kafka to PostgreSQL, with the real services.
"""

import json
import subprocess
import sys
import time
from datetime import date
from decimal import Decimal

import pytest
from kafka import KafkaConsumer
from sqlalchemy import func, select

from tastehub import config, models
from tastehub.consumer import create_consumer, process_next_batch
from tastehub.history import fill_history
from tastehub.initialize import initialize_database
from tastehub.messages import to_message
from tastehub.storage import save_transactions
from tests.integration.conftest import consume_all, publish

pytestmark = pytest.mark.integration


def read_rejected():
    """Read all the messages set aside."""
    consumer = KafkaConsumer(
        config.REJECTED_TOPIC,
        bootstrap_servers=config.KAFKA_BROKER,
        auto_offset_reset="earliest",
        consumer_timeout_ms=3_000)
    rejected = [json.loads(record.value) for record in consumer]
    consumer.close()
    return rejected


def assert_stored(engine, sales):
    """Check that the database holds exactly these sales, with all their items."""
    with engine.connect() as connection:
        stored = {
            row.transaction_id: (row.store_id, row.timestamp, row.total_amount)
            for row in connection.execute(select(models.Transaction.__table__))}
        items = {
            (row.transaction_id, row.product_id): (row.quantity, row.amount)
            for row in connection.execute(select(models.Item.__table__))}
    assert stored == {
        sale.id: (sale.store_id, sale.timestamp, sale.total_amount) for sale in sales}
    assert items == {
        (sale.id, item.product_id): (item.quantity, item.amount)
        for sale in sales for item in sale.items}


def count_sales(engine):
    with engine.connect() as connection:
        return connection.scalar(select(func.count()).select_from(models.Transaction))


def test_sales_are_stored_exactly(engine, producer, make_sales):
    sales = make_sales(250)
    publish(producer, map(to_message, sales))
    consume_all(engine, producer, 250)
    assert_stored(engine, sales)


def test_a_message_sent_twice_gives_one_sale(engine, producer, make_sales):
    sales = make_sales(3)
    # Twice in the same batch, then again later
    publish(producer, [to_message(sale) for sale in sales + sales])
    consume_all(engine, producer, 6)
    publish(producer, [to_message(sales[0])])
    consume_all(engine, producer, 1)
    assert_stored(engine, sales)


def test_invalid_messages_do_not_block_the_others(engine, producer, make_sales):
    sales = make_sales(4)
    unknown_store = sales[2]._replace(store_id=9_999)
    too_expensive = sales[3]._replace(
        total_amount=Decimal(10) ** 12,
        items=[sales[3].items[0]._replace(amount=Decimal(10) ** 12)])
    publish(producer, [
        to_message(sales[0]),
        b"not json",
        to_message(unknown_store),
        None,
        to_message(too_expensive),
        to_message(sales[1]),
    ])
    consume_all(engine, producer, 6)

    assert_stored(engine, sales[:2])
    rejected = read_rejected()
    assert len(rejected) == 4
    assert "not json" in [entry["message"] for entry in rejected]
    assert all(entry["reason"] for entry in rejected)


@pytest.mark.parametrize("failing_step", ["store_messages", "commit"])
def test_a_failure_neither_loses_nor_doubles_sales(
        engine, producer, make_sales, monkeypatch, failing_step):
    """Stop the consumer before the database write, then before the confirmation."""
    sales = make_sales(20)
    publish(producer, map(to_message, sales))

    def fail(*arguments):
        raise ConnectionError("simulated failure")

    consumer = create_consumer()
    with monkeypatch.context() as patch:
        if failing_step == "commit":
            patch.setattr(consumer, "commit", fail)
        else:
            patch.setattr("tastehub.consumer.store_messages", fail)
        with pytest.raises(ConnectionError):
            while True:
                process_next_batch(consumer, producer, engine)
    assert (count_sales(engine) > 0) == (failing_step == "commit")
    consumer.close()

    consume_all(engine, producer, 20)
    assert_stored(engine, sales)


def test_a_killed_consumer_resumes_where_it_stopped(engine, producer, make_sales):
    sales = make_sales(5_000)
    publish(producer, map(to_message, sales))
    command = [sys.executable, "-m", "tastehub.consumer"]

    def wait_for(count):
        deadline = time.monotonic() + 60
        while count_sales(engine) < count:
            assert time.monotonic() < deadline, f"only {count_sales(engine)} sales stored"
            time.sleep(0.01)

    first = subprocess.Popen(command)
    try:
        wait_for(1)
    finally:
        first.kill()  # Immediate stop, the process cannot clean up
        first.wait()
    assert count_sales(engine) < 5_000

    second = subprocess.Popen(command)
    try:
        wait_for(5_000)
    finally:
        second.kill()
        second.wait()
    assert_stored(engine, sales)


def test_initialization_and_history_keep_existing_data(engine, make_sales):
    sales = make_sales(1)
    with engine.begin() as connection:
        save_transactions(connection, sales)
    initialize_database(engine)
    assert fill_history(engine, today=date(2026, 3, 2)) == 0
    assert_stored(engine, sales)


def test_history_is_filled_once_in_an_empty_database(engine):
    count = fill_history(engine, today=date(2026, 3, 2))
    assert count > 80_000
    assert count_sales(engine) == count
    assert fill_history(engine, today=date(2026, 3, 3)) == 0
