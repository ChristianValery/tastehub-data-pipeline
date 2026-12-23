"""
Settings shared by all the services, read from environment variables.
"""

import os

from sqlalchemy import Engine, create_engine

# Valid sales are published here
TRANSACTIONS_TOPIC = os.getenv("TRANSACTIONS_TOPIC", "transactions")
# Messages that the consumer cannot store are set aside here, with the reason
REJECTED_TOPIC = os.getenv("REJECTED_TOPIC", "transactions_rejected")

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")


def create_database_engine() -> Engine:
    """Create the connection pool to PostgreSQL from the DATABASE_URL variable."""
    return create_engine(os.environ["DATABASE_URL"])
