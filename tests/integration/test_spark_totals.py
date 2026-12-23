"""
Tests of the live totals: what Spark computes must equal what SQL computes from
the sales stored by the consumer.

Spark runs in its Docker image, connected to the database and topics of the test.
"""

import subprocess
import time
from datetime import timedelta
from uuid import uuid4

import pytest
from sqlalchemy import make_url, text

from tastehub import config
from tastehub.messages import to_message
from tests.integration.conftest import NOON, consume_all, publish

pytestmark = pytest.mark.spark

# The same totals, computed by PostgreSQL from the detailed sales
WINDOW = "date_bin('10 minutes', t.timestamp, TIMESTAMPTZ '2000-01-01 00:00:00+00')"
EXPECTED_PRODUCT_TOTALS = f"""
    SELECT {WINDOW}, i.product_id, sum(i.quantity), sum(i.amount)
    FROM transactions t JOIN items i USING (transaction_id)
    GROUP BY 1, 2
"""
EXPECTED_STORE_TOTALS = f"""
    SELECT {WINDOW}, t.store_id, count(*), sum(t.total_amount)
    FROM transactions t
    GROUP BY 1, 2
"""
SPARK_PRODUCT_TOTALS = "SELECT window_start, product_id, quantity, amount FROM product_totals"
SPARK_STORE_TOTALS = "SELECT window_start, store_id, number_of_sales, amount FROM store_totals"


def run_docker(*arguments):
    return subprocess.run(["docker", *arguments], check=True, capture_output=True, text=True)


@pytest.fixture
def spark(engine, topics):
    """Start the Spark service, and return the name of its container."""
    name = f"test_spark_{uuid4().hex}"
    database_url = make_url(engine.url).set(host="postgres", port=5432)
    run_docker(
        "compose", "run", "--detach", "--no-deps", "--name", name,
        "--env", f"DATABASE_URL={database_url.render_as_string(hide_password=False)}",
        "--env", f"TRANSACTIONS_TOPIC={config.TRANSACTIONS_TOPIC}",
        # Inside the container, so that each test starts without a checkpoint
        "--env", "CHECKPOINT_DIR=/tmp/checkpoints",
        "spark")
    yield name
    logs = subprocess.run(["docker", "logs", "--tail", "60", name], capture_output=True, text=True)
    print(logs.stdout, logs.stderr)  # Shown by pytest when the test fails
    run_docker("rm", "--force", name)


def read_rows(engine, query):
    with engine.connect() as connection:
        return {tuple(row) for row in connection.execute(text(query))}


def wait_until(condition, message, timeout=120):
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, message
        time.sleep(1)


def assert_totals_become_equal(engine):
    """Wait for Spark to process everything, then compare its totals with SQL."""
    expected_products = read_rows(engine, EXPECTED_PRODUCT_TOTALS)
    expected_stores = read_rows(engine, EXPECTED_STORE_TOTALS)
    assert expected_products and expected_stores

    def are_equal():
        return (read_rows(engine, SPARK_PRODUCT_TOTALS) == expected_products
                and read_rows(engine, SPARK_STORE_TOTALS) == expected_stores)

    wait_until(are_equal, "the totals of Spark differ from those of SQL")
    # Two more Spark batches must not change anything
    time.sleep(11)
    assert are_equal()


def test_totals_equal_sql_despite_repeated_and_invalid_messages(
        engine, producer, make_sales, spark):
    # 1,000 sales over 50 minutes, so several windows
    sales = make_sales(1_000, step=timedelta(seconds=3))
    unknown_store = sales[0]._replace(id=uuid4(), store_id=9_999)
    unknown_product = sales[1]._replace(
        id=uuid4(), items=[sales[1].items[0]._replace(product_id=9_999)],
        total_amount=sales[1].items[0].amount)
    messages = [
        *map(to_message, sales),
        b"not json",
        None,
        to_message(unknown_store),
        to_message(unknown_product),
        *map(to_message, sales[:200]),
    ]
    publish(producer, messages)
    consume_all(engine, producer, len(messages))
    assert_totals_become_equal(engine)

    # Repeated again later, when the first totals are already stored
    publish(producer, map(to_message, sales[-200:]))
    new_sales = make_sales(100, start=NOON + timedelta(minutes=45), step=timedelta(seconds=3))
    publish(producer, map(to_message, new_sales))
    consume_all(engine, producer, 300)
    assert_totals_become_equal(engine)


def test_totals_are_right_after_spark_is_killed(engine, producer, make_sales, spark):
    sales = make_sales(3_000, step=timedelta(seconds=1))
    publish(producer, map(to_message, sales[:1_000]))
    wait_until(lambda: read_rows(engine, SPARK_STORE_TOTALS), "Spark has written nothing")

    publish(producer, map(to_message, sales[1_000:2_000]))
    time.sleep(3)  # Spark is likely working on these sales
    run_docker("kill", spark)
    publish(producer, map(to_message, sales[2_000:]))
    consume_all(engine, producer, 3_000)
    assert read_rows(engine, SPARK_STORE_TOTALS) != read_rows(engine, EXPECTED_STORE_TOTALS)

    run_docker("start", spark)
    assert_totals_become_equal(engine)


def test_a_very_late_sale_is_stored_but_not_counted(engine, producer, make_sales, spark):
    """This is a documented limit: Spark forgets the windows older than one hour."""
    late_sale, *recent_sales = make_sales(1) + make_sales(20, start=NOON + timedelta(hours=3))
    publish(producer, map(to_message, recent_sales))
    consume_all(engine, producer, 20)
    assert_totals_become_equal(engine)
    before = read_rows(engine, SPARK_STORE_TOTALS)

    # The last sale shows when Spark has read the late one
    marker = make_sales(1, start=NOON + timedelta(hours=3, minutes=20))
    publish(producer, map(to_message, [late_sale, *marker]))
    consume_all(engine, producer, 2)
    wait_until(lambda: read_rows(engine, SPARK_STORE_TOTALS) != before, "marker not counted")
    time.sleep(6)

    difference = read_rows(engine, EXPECTED_STORE_TOTALS) - read_rows(engine, SPARK_STORE_TOTALS)
    assert difference == {(late_sale.timestamp, late_sale.store_id, 1, late_sale.total_amount)}
