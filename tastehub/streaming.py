"""
Compute live totals with Spark and store them in PostgreSQL.

Sales are read from Kafka and summed by 10-minute window, per product and per store.

- A message received twice counts once: sales are recognized by their identifier.
- PostgreSQL holds one row per window and product (or store). When new sales
  arrive, the row is replaced by the new total: nothing is added to the old one,
  so writing the same result again after a failure changes nothing.
- Spark saves its position and its running totals in a checkpoint folder, and
  resumes from there after a stop.
"""

import logging
import os
from datetime import UTC, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import (
    ArrayType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from sqlalchemy import Engine, select
from sqlalchemy.dialects.postgresql import insert

from tastehub import config, models
from tastehub.messages import InvalidMessageError, parse_message

WINDOW_DURATION = "10 minutes"
# Sales that arrive later than this are ignored, so that Spark can forget old windows
MAX_DELAY = "1 hour"
TRIGGER_INTERVAL = "5 seconds"
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/checkpoints")

AMOUNT_TYPE = DecimalType(10, 2)
SALE_TYPE = StructType([
    StructField("transaction_id", StringType()),
    StructField("store_id", IntegerType()),
    StructField("timestamp", TimestampType()),
    StructField("total_amount", AMOUNT_TYPE),
    StructField("items", ArrayType(StructType([
        StructField("product_id", IntegerType()),
        StructField("quantity", IntegerType()),
        StructField("amount", AMOUNT_TYPE),
    ]))),
])

logger = logging.getLogger(__name__)


def create_parser(store_ids: frozenset[int], product_ids: frozenset[int]):
    """
    Create the Spark function that converts a Kafka message to a sale.

    It gives null for the messages that the consumer rejects: invalid ones, and
    those with a store or a product missing from the catalogue.
    """
    @F.udf(returnType=SALE_TYPE, useArrow=False)
    def parse(message):
        try:
            sale = parse_message(message)
        except InvalidMessageError:
            return None
        if sale.store_id not in store_ids:
            return None
        if any(item.product_id not in product_ids for item in sale.items):
            return None
        return (
            str(sale.id), sale.store_id, sale.timestamp, sale.total_amount,
            [tuple(item) for item in sale.items])

    return parse


def read_sales(spark: SparkSession, parse) -> DataFrame:
    """Read the valid sales from Kafka, each one only once."""
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BROKER)
        .option("subscribe", config.TRANSACTIONS_TOPIC)
        .option("startingOffsets", "earliest")  # Only used without a checkpoint
        .load()
        .select(parse("value").alias("sale"))
        .where("sale IS NOT NULL")
        .select("sale.*")
        .withWatermark("timestamp", MAX_DELAY)
        # The time is part of the key so that Spark can forget old identifiers
        .dropDuplicates(["transaction_id", "timestamp"])
    )


def compute_product_totals(sales: DataFrame) -> DataFrame:
    """Sum the quantities and the amounts of each product by window."""
    return (
        sales
        .select("timestamp", F.explode("items").alias("item"))
        .groupBy(F.window("timestamp", WINDOW_DURATION), "item.product_id")
        .agg(F.sum("item.quantity").alias("quantity"), F.sum("item.amount").alias("amount"))
    )


def compute_store_totals(sales: DataFrame) -> DataFrame:
    """Count the sales and sum the amounts of each store by window."""
    return (
        sales
        .groupBy(F.window("timestamp", WINDOW_DURATION), "store_id")
        .agg(F.count("*").alias("number_of_sales"), F.sum("total_amount").alias("amount"))
    )


def save_totals(engine: Engine, table: type[models.Base], rows: list[dict]) -> None:
    """Insert totals, or replace those already stored for the same window."""
    if not rows:
        return
    statement = insert(table)
    keys = [column.name for column in table.__table__.primary_key]
    statement = statement.on_conflict_do_update(
        index_elements=keys,
        set_={name: statement.excluded[name] for name in rows[0] if name not in keys})
    with engine.begin() as connection:
        connection.execute(statement, rows)


def start_query(totals: DataFrame, engine: Engine, table: type[models.Base]) -> StreamingQuery:
    """Start to write the totals to a table, each time they change."""
    name = table.__tablename__

    def save_batch(batch: DataFrame, batch_id: int) -> None:
        # A batch only holds the totals that changed: a few dozen rows
        rows = [
            row.asDict()
            for row in batch
            .withColumn("window_start", F.unix_timestamp("window.start"))
            .drop("window")
            .collect()
        ]
        for row in rows:
            row["window_start"] = datetime.fromtimestamp(row["window_start"], UTC)
        save_totals(engine, table, rows)
        logger.info("Batch %s: %s rows written to %s", batch_id, len(rows), name)

    return (
        totals.writeStream
        .queryName(name)
        .outputMode("update")
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/{name}")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .foreachBatch(save_batch)
        .start()
    )


def main() -> None:
    """Compute the totals until the service is stopped."""
    logging.basicConfig(level=logging.INFO)
    logging.getLogger("py4j").setLevel(logging.WARNING)
    engine = config.create_database_engine()
    with engine.connect() as connection:
        store_ids = frozenset(connection.scalars(select(models.Store.store_id)))
        product_ids = frozenset(connection.scalars(select(models.Product.product_id)))

    spark = (
        SparkSession.builder
        .appName("TasteHub live totals")
        # The default of 200 partitions is meant for clusters
        .config("spark.sql.shuffle.partitions", 2)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    sales = read_sales(spark, create_parser(store_ids, product_ids))
    start_query(compute_product_totals(sales), engine, models.ProductTotal)
    start_query(compute_store_totals(sales), engine, models.StoreTotal)
    # If one query fails, the error is raised here and Docker restarts the service
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
