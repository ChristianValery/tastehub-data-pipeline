"""
Generate the sales of the last 90 days and store them, without going through Kafka.

Nothing is done when the database already holds sales.
"""

import logging
from collections.abc import Iterator
from datetime import date, datetime, timedelta

from sqlalchemy import Engine, select

from tastehub import config, models
from tastehub.sales import Transaction
from tastehub.simulator import TIMEZONE, TransactionSimulator
from tastehub.storage import create_simulator, save_transactions

HISTORY_DAYS = 90
BASE_TRANSACTIONS_PER_DAY = 1_000
RANDOM_SEED = 42

logger = logging.getLogger(__name__)


def generate_history(simulator: TransactionSimulator, today: date) -> Iterator[list[Transaction]]:
    """
    Generate the sales of each past day, one day at a time.

    The history ends yesterday: today's sales come from the live stream.
    """
    for days_ago in range(HISTORY_DAYS, 0, -1):
        yield simulator.generate_transactions_for_day(
            today - timedelta(days=days_ago), BASE_TRANSACTIONS_PER_DAY)


def fill_history(engine: Engine, today: date) -> int:
    """
    Store the history and return the number of sales added.

    Everything is written in one database transaction: after a failure the
    database is still empty, and the script can run again.
    """
    with engine.begin() as connection:
        if connection.execute(select(models.Transaction).limit(1)).first() is not None:
            return 0
        simulator = create_simulator(connection, seed=RANDOM_SEED)
        return sum(
            save_transactions(connection, transactions)
            for transactions in generate_history(simulator, today))


def main() -> None:
    """Fill the history if the database holds no sale."""
    logging.basicConfig(level=logging.INFO)
    count = fill_history(config.create_database_engine(), datetime.now(TIMEZONE).date())
    if count:
        logger.info("%s historical sales stored", count)
    else:
        logger.info("Sales already stored, nothing to do")


if __name__ == "__main__":
    main()
