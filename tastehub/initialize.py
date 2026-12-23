"""
Create the database tables, the catalogue and the Kafka topics.

Only what is missing is created, so this script can run at every start without
touching the existing data.
"""

import csv
import logging
from importlib.resources import files

from kafka import KafkaAdminClient
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError
from sqlalchemy import Connection, Engine, insert, select

from tastehub import config, models

logger = logging.getLogger(__name__)


def read_seed(name: str) -> list[dict[str, str]]:
    """Read one of the CSV files of the catalogue."""
    text = files("tastehub").joinpath("seeds", f"{name}.csv").read_text(encoding="utf-8")
    return list(csv.DictReader(text.splitlines()))


def fill_if_empty(connection: Connection, table: type[models.Base], name: str) -> None:
    """Fill a table from its CSV file, unless it already has rows."""
    if connection.execute(select(table).limit(1)).first() is not None:
        logger.info("Table %s already filled", name)
        return
    # CSV values are text: each one is converted to the type of its column
    columns = table.__table__.columns
    rows = [
        {column: columns[column].type.python_type(value) for column, value in row.items()}
        for row in read_seed(name)
    ]
    connection.execute(insert(table), rows)
    logger.info("Table %s filled with %s rows", name, len(rows))


def initialize_database(engine: Engine) -> None:
    """Create the missing tables and fill the catalogue."""
    with engine.begin() as connection:
        models.Base.metadata.create_all(connection)
        fill_if_empty(connection, models.Product, "products")
        fill_if_empty(connection, models.Store, "stores")


def create_topics(admin: KafkaAdminClient, names: list[str]) -> None:
    """Create the missing Kafka topics."""
    for name in names:
        try:
            admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)])
            logger.info("Topic %s created", name)
        except TopicAlreadyExistsError:
            logger.info("Topic %s already exists", name)


def main() -> None:
    """Prepare PostgreSQL and Kafka."""
    logging.basicConfig(level=logging.INFO)
    initialize_database(config.create_database_engine())
    admin = KafkaAdminClient(bootstrap_servers=config.KAFKA_BROKER)
    create_topics(admin, [config.TRANSACTIONS_TOPIC, config.REJECTED_TOPIC])
    admin.close()


if __name__ == "__main__":
    main()
