"""
Read sales from Kafka and store them in PostgreSQL.

Order of the operations for each batch of messages:

1. store the valid sales in PostgreSQL;
2. send the invalid messages to a separate topic, with the reason;
3. confirm to Kafka that the batch is processed.

If the service stops before the third operation, Kafka delivers the batch again.
No sale is lost, and those already stored are recognized by their identifier.
"""

import json
import logging

from kafka import KafkaConsumer, KafkaProducer
from sqlalchemy import Engine
from sqlalchemy.exc import DataError, IntegrityError

from tastehub import config
from tastehub.messages import InvalidMessageError, parse_message
from tastehub.storage import save_transactions

CONSUMER_GROUP = "sales_storage"
MAX_BATCH_SIZE = 100
POLL_TIMEOUT_MS = 1_000
SEND_TIMEOUT_SECONDS = 30

logger = logging.getLogger(__name__)


def create_consumer() -> KafkaConsumer:
    """Connect to Kafka, without the automatic confirmation of messages."""
    return KafkaConsumer(
        config.TRANSACTIONS_TOPIC,
        bootstrap_servers=config.KAFKA_BROKER,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        max_poll_records=MAX_BATCH_SIZE)


def store_messages(
        engine: Engine, messages: list[bytes | None]) -> tuple[int, list[tuple[bytes | None, str]]]:
    """
    Store the valid sales of a batch.

    Returns the number of new sales and the rejected messages with their reason.
    A database outage is not a rejection: the error is raised, and the batch
    will be delivered again.
    """
    valid, rejected = [], []
    for message in messages:
        try:
            valid.append((message, parse_message(message)))
        except InvalidMessageError as error:
            rejected.append((message, str(error)))

    try:
        with engine.begin() as connection:
            return save_transactions(connection, [sale for _, sale in valid]), rejected
    except (DataError, IntegrityError):
        logger.warning("The database refused the batch, sales are now stored one by one")

    # At least one sale breaks a rule of the database, such as an unknown store
    stored = 0
    for message, sale in valid:
        try:
            with engine.begin() as connection:
                stored += save_transactions(connection, [sale])
        except (DataError, IntegrityError) as error:
            rejected.append((message, str(error.orig).strip()))
    return stored, rejected


def process_next_batch(consumer: KafkaConsumer, producer: KafkaProducer, engine: Engine) -> int:
    """Process the next messages and return how many were read."""
    records = consumer.poll(timeout_ms=POLL_TIMEOUT_MS)
    messages = [record.value for partition in records.values() for record in partition]
    if not messages:
        return 0

    stored, rejected = store_messages(engine, messages)
    for message, reason in rejected:
        logger.warning("Message rejected: %s", reason)
        text = None if message is None else message.decode("utf-8", errors="replace")
        producer.send(
            config.REJECTED_TOPIC,
            json.dumps({"reason": reason, "message": text}).encode("utf-8"),
        ).get(SEND_TIMEOUT_SECONDS)

    consumer.commit()
    logger.info(
        "%s messages read, %s new sales, %s rejected", len(messages), stored, len(rejected))
    return len(messages)


def main() -> None:
    """Process messages until the service is stopped."""
    logging.basicConfig(level=logging.INFO)
    logging.getLogger("kafka").setLevel(logging.WARNING)
    engine = config.create_database_engine()
    consumer = create_consumer()
    producer = KafkaProducer(bootstrap_servers=config.KAFKA_BROKER, acks="all")
    while True:
        process_next_batch(consumer, producer, engine)


if __name__ == "__main__":
    main()
