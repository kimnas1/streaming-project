"""Spark Structured Streaming: Kafka `trades` -> candles, spreads, Parquet history.

Three streaming queries over the same source:
  1. candles   10-second OHLC + VWAP + volume per exchange/symbol  -> Kafka `candles`  (update mode)
  2. spreads   10-second cross-exchange price spread per symbol    -> Kafka `spreads`  (update mode)
  3. history   1-minute OHLC candles, finalized after the watermark -> Parquet           (append mode)

All windows are in event time (trade timestamp), with a watermark to bound
state and tolerate late events.
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9094")
DATA_DIR = os.getenv("DATA_DIR", "/data")
TRIGGER = os.getenv("TRIGGER", "2 seconds")
MAX_OFFSETS = int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "100000"))
EXCHANGES = ["binance", "coinbase", "kraken"]

schema = T.StructType([
    T.StructField("exchange", T.StringType()),
    T.StructField("symbol", T.StringType()),
    T.StructField("price", T.DoubleType()),
    T.StructField("size", T.DoubleType()),
    T.StructField("side", T.StringType()),
    T.StructField("ts", T.LongType()),
])


def ohlc(df, window: str):
    return (
        df.groupBy(F.window("event_time", window).alias("w"), "exchange", "symbol")
        .agg(
            # offset breaks ties between trades with the same millisecond timestamp;
            # one exchange:symbol key lives in one partition, so offsets give its order
            F.min_by("price", F.struct("event_time", "offset")).alias("open"),
            F.max("price").alias("high"),
            F.min("price").alias("low"),
            F.max_by("price", F.struct("event_time", "offset")).alias("close"),
            F.sum("size").alias("volume"),
            F.sum(F.col("price") * F.col("size")).alias("notional"),
            F.count("*").alias("trades"),
            F.sum(F.when(F.col("side") == "buy", F.col("size")).otherwise(0.0)).alias("buy_volume"),
        )
        .withColumn("vwap", F.col("notional") / F.col("volume"))
        .withColumn("start", F.unix_millis(F.col("w.start")))
        .withColumn("end", F.unix_millis(F.col("w.end")))
        .drop("w")
    )


def to_kafka(df, topic: str, name: str):
    return (
        df.select(
            F.col("symbol").alias("key"),
            F.to_json(F.struct(*df.columns)).alias("value"),
        )
        .writeStream.queryName(name)
        .format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("topic", topic)
        .option("checkpointLocation", f"{DATA_DIR}/checkpoints/{name}")
        .outputMode("update")
        .trigger(processingTime=TRIGGER)
        .start()
    )


def main():
    spark = SparkSession.builder.appName("crypto-market-stream").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    trades = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", "trades")
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", MAX_OFFSETS)  # backpressure: bounded catch-up batches
        .load()
        .select(F.from_json(F.col("value").cast("string"), schema).alias("t"), "offset")
        .select("t.*", "offset")
        .where(F.col("price") > 0)
        .withColumn("event_time", F.timestamp_millis("ts"))
        .withWatermark("event_time", "10 seconds")
    )

    # 1. live 10s candles, updated every trigger while the window is open
    to_kafka(ohlc(trades, "10 seconds"), "candles", "candles")

    # 2. cross-exchange spread: average price per exchange inside the same window
    per_exchange = [
        F.avg(F.when(F.col("exchange") == ex, F.col("price"))).alias(ex) for ex in EXCHANGES
    ]
    spreads = (
        trades.where(F.col("exchange").isin(EXCHANGES))
        .groupBy(F.window("event_time", "10 seconds").alias("w"), "symbol")
        .agg(*per_exchange)
        .withColumn("best_high", F.greatest(*EXCHANGES))
        .withColumn("best_low", F.least(*EXCHANGES))
        .where(F.size(F.array_compact(F.array(*EXCHANGES))) >= 2)  # needs >= 2 exchanges
        .withColumn("spread", F.col("best_high") - F.col("best_low"))
        .withColumn("spread_bps", F.col("spread") / F.col("best_low") * 1e4)
        .withColumn("start", F.unix_millis(F.col("w.start")))
        .withColumn("end", F.unix_millis(F.col("w.end")))
        .drop("w")
    )
    to_kafka(spreads, "spreads", "spreads")

    # 3. 1-minute candles: emitted once, after the watermark closes the window
    (
        ohlc(trades, "1 minute")
        .withColumn("date", F.to_date(F.timestamp_millis("start")))
        .writeStream.queryName("history")
        .format("parquet")
        .option("path", f"{DATA_DIR}/history/candles_1m")
        .option("checkpointLocation", f"{DATA_DIR}/checkpoints/history")
        .partitionBy("date", "symbol")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
