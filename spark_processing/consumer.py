"""PySpark Structured Streaming consumer aligned with the Kafka producer contract.

Reads JSON events from settings.KAFKA_TOPIC_CRYPTO (default: 'crypto-events')
using environment-based PostgreSQL credentials (zero hardcoded secrets) and
writes validated records into the crypto_events table.
"""

import os
from event_sink import write_to_postgres
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, from_json, to_timestamp
from pyspark.sql.types import DoubleType, StringType, StructField, StructType


def get_crypto_event_schema() -> StructType:
    """Matches api_service.schemas.CryptoPrice JSON emitted by kafka_service/producer.py."""
    return StructType([
        StructField("event_id", StringType(), True),
        StructField("coin_id", StringType(), False),
        StructField("coin_name", StringType(), True),
        StructField("symbol", StringType(), True),
        StructField("price_usd", DoubleType(), False),
        StructField("price_change_24h", DoubleType(), True),
        StructField("price_change_pct_24h", DoubleType(), True),
        StructField("market_cap", DoubleType(), True),
        StructField("volume_24h", DoubleType(), True),
        StructField("high_24h", DoubleType(), True),
        StructField("low_24h", DoubleType(), True),
        StructField("fetched_at", StringType(), True),
        StructField("source", StringType(), True),
    ])


def main() -> None:
    kafka_bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    kafka_topic = os.environ.get("KAFKA_TOPIC_CRYPTO", "crypto-events")

    spark = (
        SparkSession.builder
        .appName("CryptoSparkConsumer")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )

    schema = get_crypto_event_schema()

    df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", kafka_topic)
        .option("maxOffsetsPerTrigger", 5000)
        .option("startingOffsets", "earliest")
        .load()
        .select(from_json(col("value").cast("string"), schema).alias("data"))
        .select("data.*")
        .filter(col("coin_id").isNotNull() & (col("price_usd") > 0))
        .withColumn("fetched_at", to_timestamp(col("fetched_at")))
        .withColumn("processed_at", current_timestamp())
    )

    query = (
        df.writeStream
        .foreachBatch(write_to_postgres)
        .option("checkpointLocation", os.environ.get("SPARK_CHECKPOINT_DIR", "/tmp/spark_checkpoints/crypto"))
        .outputMode("append")
        .start()
    )

    print(f"Spark Consumer started. Subscribed to topic '{kafka_topic}'...")
    query.awaitTermination()


if __name__ == "__main__":
    main()
