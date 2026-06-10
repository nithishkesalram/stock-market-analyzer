import os

import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    current_timestamp,
    expr,
    from_json,
    lit,
    max as spark_max,
    min as spark_min,
    row_number,
    to_timestamp,
    when,
    window,
)
from pyspark.sql.types import DoubleType, StringType, StructField, StructType
from pyspark.sql.window import Window


KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "stock-prices")

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "stock_analytics")
POSTGRES_USER = os.getenv("POSTGRES_USER", "stock")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "stockpass")

JDBC_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
CHECKPOINT_BASE_LOCATION = os.getenv(
    "CHECKPOINT_LOCATION",
    "/tmp/spark-checkpoints/stock-market-analytics",
)
WINDOW_DURATION = os.getenv("WINDOW_DURATION", "1 minute")
SLIDE_DURATION = os.getenv("SLIDE_DURATION", "10 seconds")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "10 seconds")
WATERMARK_DELAY = os.getenv("WATERMARK_DELAY", "2 minutes")

STOCK_SCHEMA = StructType(
    [
        StructField("symbol", StringType(), nullable=False),
        StructField("price", DoubleType(), nullable=False),
        StructField("timestamp", StringType(), nullable=False),
    ]
)


def build_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("RealTimeStockMarketAnalytics")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


spark = build_spark_session()
spark.sparkContext.setLogLevel("WARN")


def jdbc_writer(dataframe, table_name: str, mode: str = "append") -> None:
    (
        dataframe.write.format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", table_name)
        .option("user", POSTGRES_USER)
        .option("password", POSTGRES_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .mode(mode)
        .save()
    )


def upsert_latest_prices(rows) -> None:
    if not rows:
        return

    payload = [(row["symbol"], float(row["price"]), row["event_time"]) for row in rows]
    statement = """
        INSERT INTO stock_latest_prices (symbol, price, event_time, updated_at)
        VALUES (%s, %s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (symbol) DO UPDATE
        SET price = EXCLUDED.price,
            event_time = EXCLUDED.event_time,
            updated_at = CURRENT_TIMESTAMP
        WHERE stock_latest_prices.event_time <= EXCLUDED.event_time;
    """

    with psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    ) as connection:
        with connection.cursor() as cursor:
            cursor.executemany(statement, payload)


def process_raw_batch(batch_df, batch_id: int) -> None:
    if batch_df.rdd.isEmpty():
        return

    clean_batch = (
        batch_df.dropna(subset=["symbol", "price", "event_time"])
        .select(
            col("symbol"),
            col("price"),
            col("event_time"),
        )
        .persist()
    )

    try:
        if clean_batch.rdd.isEmpty():
            return

        raw_rows = clean_batch.select(
            col("symbol"),
            col("price"),
            col("event_time"),
            current_timestamp().alias("ingested_at"),
        )
        jdbc_writer(raw_rows, "raw_stock_prices")

        latest_rank = Window.partitionBy("symbol").orderBy(col("event_time").desc())
        latest_rows = (
            clean_batch.withColumn("rank", row_number().over(latest_rank))
            .filter(col("rank") == 1)
            .select("symbol", "price", "event_time")
            .collect()
        )
        upsert_latest_prices(latest_rows)

        print(f"Processed raw batch {batch_id}", flush=True)
    finally:
        clean_batch.unpersist()


def process_analytics_batch(batch_df, batch_id: int) -> None:
    if batch_df.rdd.isEmpty():
        return

    analytics_rows = batch_df.select(
        col("symbol"),
        col("window_start"),
        col("window_end"),
        col("moving_average"),
        col("highest_price"),
        col("lowest_price"),
        col("opening_price"),
        col("latest_price"),
        col("price_trend"),
        current_timestamp().alias("calculated_at"),
    )
    jdbc_writer(analytics_rows, "stock_analytics")
    print(f"Processed analytics batch {batch_id}", flush=True)


kafka_stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
)

events = (
    kafka_stream.selectExpr("CAST(value AS STRING) AS json_payload")
    .select(from_json(col("json_payload"), STOCK_SCHEMA).alias("data"))
    .select(
        col("data.symbol").alias("symbol"),
        col("data.price").alias("price"),
        to_timestamp(col("data.timestamp"), "yyyy-MM-dd HH:mm:ss").alias("event_time"),
    )
    .dropna(subset=["symbol", "price", "event_time"])
)

raw_query = (
    events.writeStream.foreachBatch(process_raw_batch)
    .option("checkpointLocation", f"{CHECKPOINT_BASE_LOCATION}/raw")
    .trigger(processingTime=TRIGGER_INTERVAL)
    .start()
)

analytics_stream = (
    events.withWatermark("event_time", WATERMARK_DELAY)
    .groupBy(
        col("symbol"),
        window(col("event_time"), WINDOW_DURATION, SLIDE_DURATION),
    )
    .agg(
        avg("price").alias("moving_average"),
        spark_max("price").alias("highest_price"),
        spark_min("price").alias("lowest_price"),
        expr("min_by(price, event_time)").alias("opening_price"),
        expr("max_by(price, event_time)").alias("latest_price"),
    )
    .withColumn(
        "price_trend",
        when(col("latest_price") > col("opening_price"), lit("UP"))
        .when(col("latest_price") < col("opening_price"), lit("DOWN"))
        .otherwise(lit("STABLE")),
    )
    .select(
        col("symbol"),
        col("window").getField("start").alias("window_start"),
        col("window").getField("end").alias("window_end"),
        col("moving_average"),
        col("highest_price"),
        col("lowest_price"),
        col("opening_price"),
        col("latest_price"),
        col("price_trend"),
    )
)

analytics_query = (
    analytics_stream.writeStream.foreachBatch(process_analytics_batch)
    .outputMode("update")
    .option("checkpointLocation", f"{CHECKPOINT_BASE_LOCATION}/analytics")
    .trigger(processingTime=TRIGGER_INTERVAL)
    .start()
)

spark.streams.awaitAnyTermination()
