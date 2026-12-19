"""PySpark batch transformations on crypto price data using env-based JDBC config."""

import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from api_service.config import get_settings

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def create_spark_session() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("CryptoTransformations")
        .master("local[*]")
        .config("spark.jars", "spark_processing/postgresql-42.7.3.jar")
        .getOrCreate()
    )
    logger.info("SparkSession created successfully")
    return spark


def read_crypto_from_postgres(spark: SparkSession):
    settings = get_settings()
    properties = {
        "user": settings.POSTGRES_USER,
        "password": settings.POSTGRES_PASSWORD,
        "driver": "org.postgresql.Driver",
        "options": "-c TimeZone=UTC",
    }
    df = spark.read.jdbc(
        url=settings.JDBC_POSTGRES_URL,
        table="crypto_events",
        properties=properties,
    )
    logger.info("Loaded %d rows from crypto_events", df.count())
    return df


def filter_high_value_coins(df):
    return df.filter(df.price_usd > 1.0)


def average_price_per_coin(df):
    return df.groupBy("coin_id").agg(
        F.avg("price_usd").alias("avg_price"),
        F.max("price_usd").alias("max_price"),
        F.min("price_usd").alias("min_price"),
        F.stddev_samp("price_usd").alias("volatility_std"),
        F.count("price_usd").alias("total_records"),
    )


def add_price_category(df):
    return df.withColumn(
        "price_category",
        F.when(df.price_usd > 1000, "HIGH")
        .when(df.price_usd > 1, "MID")
        .otherwise("LOW"),
    )


def window_analysis(df):
    window_by_price = Window.partitionBy("coin_id").orderBy(F.desc("price_usd"))
    window_by_time = Window.partitionBy("coin_id").orderBy("fetched_at")

    return (
        df.withColumn("price_rank", F.rank().over(window_by_price))
        .withColumn("prev_price", F.lag("price_usd", 1).over(window_by_time))
        .withColumn("row_num", F.row_number().over(window_by_time))
        .withColumn("price_change", F.round(F.col("price_usd") - F.col("prev_price"), 8))
    )


def write_aggregations_to_postgres(avg_df) -> None:
    settings = get_settings()
    properties = {
        "user": settings.POSTGRES_USER,
        "password": settings.POSTGRES_PASSWORD,
        "driver": "org.postgresql.Driver",
    }
    avg_df.write.jdbc(
        url=settings.JDBC_POSTGRES_URL,
        table="crypto_aggregations",
        mode="overwrite",
        properties=properties,
    )
    logger.info("Aggregations written to crypto_aggregations table")


if __name__ == "__main__":
    spark = create_spark_session()
    try:
        df = read_crypto_from_postgres(spark)
        avg_df = average_price_per_coin(df)
        write_aggregations_to_postgres(avg_df)
        window_df = window_analysis(df)
        window_df.select("coin_id", "price_usd", "prev_price", "price_change", "row_num").show(10)
    finally:
        spark.stop()
