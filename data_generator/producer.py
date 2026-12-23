"""
This script generates transactions in real-time and sends them to Kafka.

The transactions are generated based on products, stores, and probabilities.
The pace follows the opening hours and the rush hours of the stores.

The transactions are sent to the Kafka topic 'transactions_topic'.
"""


import json
import logging
import os
from datetime import datetime
from decimal import Decimal
from time import sleep

import pandas as pd
from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
from sqlalchemy import create_engine
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import sessionmaker

from transaction_generator import Product, Store, TransactionSimulator

# Configure logging
logging.basicConfig(level=logging.INFO,
                    format='%(asctime)s - %(levelname)s - %(message)s')

# Load environment variables
load_dotenv()

# Kafka Configuration
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'kafka:9092')
TRANSACTION_TOPIC = 'transactions_topic'
DATABASE_URL = os.getenv('DATABASE_URL')

# Ten times the pace of the historical data, so that the live view keeps moving
BASE_TRANSACTIONS_PER_DAY = 10_000
CLOSED_STORES_WAIT_SECONDS = 60


# Initialize database connection
engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


def load_products() -> tuple[list[Product], list[float]]:
    """
    Load products information from the database.
    """
    try:
        products_df = pd.read_sql_table('products', engine)
        return [
            Product(row['product_id'], row['name'],
                    Decimal(str(row['price'])), row['category'])
            for _, row in products_df.iterrows()
        ], products_df["probability"].tolist()
    except SQLAlchemyError as e:
        logging.error("Failed to read products from database: %s", e)
        return [], []


def load_stores() -> tuple[list[Store], list[float]]:
    """
    Load stores information from the database.
    """
    try:
        stores_df = pd.read_sql_table('stores', engine)
        stores_list = [
            Store(row['store_id'], row['name'], row['city'])
            for _, row in stores_df.iterrows()
        ]
        stores_df["probability"] = stores_df["population"] / \
            stores_df["population"].sum()
        return stores_list, stores_df["probability"].tolist()
    except SQLAlchemyError as e:
        logging.error("Failed to read stores from database: %s", e)
        return [], []


def connect_kafka(retries: int = 5) -> KafkaProducer:
    """
    Initialize KafkaProducer with retries.
    """
    for attempt in range(retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode('utf-8')
            )
            logging.info("Connected to Kafka at %s", KAFKA_BROKER)
            return producer
        except NoBrokersAvailable as e:
            logging.error(
                "Attempt %s: Failed to connect to Kafka: %s", attempt + 1, e)
            sleep(5)
    raise NoBrokersAvailable("Failed to connect to Kafka after 5 attempts")


def produce_transactions(
        simulator: TransactionSimulator,
        producer: KafkaProducer):
    """
    Generates and sends transactions to Kafka one at a time.
    """
    while True:
        now = datetime.now()
        waiting_time = simulator.get_seconds_until_next_transaction(
            now, BASE_TRANSACTIONS_PER_DAY)

        if waiting_time is None:
            sleep(CLOSED_STORES_WAIT_SECONDS)
            continue

        transaction = simulator.generate_transaction(now)
        # JSON has no date or decimal type: they are sent as text and as numbers
        transaction_dict = {
            "store_id": transaction.store_id,
            "timestamp": transaction.timestamp.strftime('%Y-%m-%d %H:%M:%S'),
            "total_amount": float(transaction.total_amount),
            "items": [
                {
                    "product_id": item.product_id,
                    "quantity": item.quantity,
                    "amount": float(item.amount)
                } for item in transaction.items
            ]
        }

        producer.send(TRANSACTION_TOPIC, value=transaction_dict)
        logging.info("Sent transaction to Kafka: %s", transaction_dict)

        sleep(waiting_time)


def main():
    """
    Main function to generate transactions and send them to Kafka.
    """
    # Load products and stores
    products, product_probabilities = load_products()
    stores, store_probabilities = load_stores()

    # Initialize transaction generator
    simulator = TransactionSimulator(
        products, stores, store_probabilities, product_probabilities)

    # Initialize Kafka Producer
    producer = connect_kafka()

    # Produce transactions
    produce_transactions(simulator, producer)


if __name__ == "__main__":
    main()
