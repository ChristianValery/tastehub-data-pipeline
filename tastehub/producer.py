"""
Generate live sales and send them to Kafka.

The pace follows the opening hours and the rush hours of the stores. When they
are closed, `--count 100` sends 100 sales at once, dated from the last opening.
`--day 2026-03-02` sends a whole day of sales at once, as many as in the history.
"""

import argparse
import logging
from datetime import date, datetime, timedelta
from time import sleep

from kafka import KafkaProducer

from tastehub import config, history
from tastehub.messages import to_message
from tastehub.sales import Transaction
from tastehub.simulator import TIMEZONE, TransactionSimulator, get_activity_weight
from tastehub.storage import create_simulator

# Ten times the pace of the historical data, so that the live view keeps moving
BASE_TRANSACTIONS_PER_DAY = 10_000
CLOSED_STORES_WAIT_SECONDS = 60
SEND_TIMEOUT_SECONDS = 30

logger = logging.getLogger(__name__)


def create_producer() -> KafkaProducer:
    """Connect to Kafka. A message counts as sent once Kafka has stored it."""
    return KafkaProducer(bootstrap_servers=config.KAFKA_BROKER, acks="all")


def send(producer: KafkaProducer, transaction: Transaction) -> None:
    """Send a sale and wait for the confirmation of Kafka."""
    producer.send(config.TRANSACTIONS_TOPIC, to_message(transaction)).get(SEND_TIMEOUT_SECONDS)


def get_last_opening(now: datetime) -> datetime:
    """Return the given time if stores are open, or the last minute they were."""
    moment = now
    while get_activity_weight(moment) == 0.0:
        moment = moment.replace(minute=59, second=0, microsecond=0) - timedelta(hours=1)
    return moment


def send_batch(producer: KafkaProducer, simulator: TransactionSimulator, count: int) -> None:
    """Send a number of sales at once."""
    moment = get_last_opening(datetime.now(TIMEZONE))
    for _ in range(count):
        send(producer, simulator.generate_transaction(moment))
    logger.info("%s sales sent, dated %s", count, moment)


def send_day(producer: KafkaProducer, simulator: TransactionSimulator, day: date) -> None:
    """Send all the sales of a day at once, in chronological order."""
    transactions = simulator.generate_transactions_for_day(
        day, history.BASE_TRANSACTIONS_PER_DAY)
    if not transactions:
        raise SystemExit(f"Stores are closed on {day:%A %d %B %Y}")
    for transaction in transactions:
        send(producer, transaction)
    logger.info("%s sales sent for %s", len(transactions), day)


def send_live_sales(producer: KafkaProducer, simulator: TransactionSimulator) -> None:
    """Send sales one at a time, at the pace of the simulated stores."""
    while True:
        now = datetime.now(TIMEZONE)
        waiting_time = simulator.get_seconds_until_next_transaction(
            now, BASE_TRANSACTIONS_PER_DAY)
        if waiting_time is None:
            logger.info("Stores are closed")
            sleep(CLOSED_STORES_WAIT_SECONDS)
            continue

        transaction = simulator.generate_transaction(now)
        send(producer, transaction)
        logger.info("Sale %s sent: %s euros", transaction.id, transaction.total_amount)
        sleep(waiting_time)


def main() -> None:
    """Send live sales, a fixed number of sales or a day of sales."""
    parser = argparse.ArgumentParser(description=__doc__)
    choice = parser.add_mutually_exclusive_group()
    choice.add_argument("--count", type=int, help="send this number of sales, then stop")
    choice.add_argument(
        "--day", type=date.fromisoformat, help="send the sales of this day, then stop")
    arguments = parser.parse_args()

    logging.basicConfig(level=logging.INFO)
    logging.getLogger("kafka").setLevel(logging.WARNING)
    with config.create_database_engine().connect() as connection:
        simulator = create_simulator(connection)
    producer = create_producer()

    if arguments.day is not None:
        send_day(producer, simulator, arguments.day)
    elif arguments.count is not None:
        send_batch(producer, simulator, arguments.count)
    else:
        send_live_sales(producer, simulator)


if __name__ == "__main__":
    main()
