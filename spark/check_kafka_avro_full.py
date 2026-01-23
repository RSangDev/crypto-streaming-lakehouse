#!/usr/bin/env python3
# check_kafka_avro_full.py - modified to use non-union reader schema
# Diagnostics for Kafka Avro payloads (raw vs cleaned), including event_time heuristics.

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, expr, from_unixtime, to_timestamp, when, lit, coalesce
from pyspark.sql.avro.functions import from_avro

def make_event_time_from_ts(ts_num_col):
    """
    Return a Column expression that converts numeric timestamps of varying magnitudes
    into a proper timestamp (heuristic):
      - > 1e17 -> nanoseconds
      - > 1e14 -> microseconds
      - > 1e12 -> milliseconds
      - > 1e9  -> seconds
    """
    return when(ts_num_col.isNull(), None) \
        .when(ts_num_col > 1e17,
              from_unixtime((ts_num_col / 1e9)).cast("timestamp")) \
        .when(ts_num_col > 1e14,
              from_unixtime((ts_num_col / 1e6)).cast("timestamp")) \
        .when(ts_num_col > 1e12,
              from_unixtime((ts_num_col / 1e3)).cast("timestamp")) \
        .when(ts_num_col > 1e9,
              from_unixtime(ts_num_col).cast("timestamp")) \
        .otherwise(None)

def main():
    spark = (
        SparkSession.builder
        .appName("check-kafka-avro-full")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Use the non-union reader schema to match data format
    avro_schema = '''
    {
      "type":"record","name":"TradeReader","fields":[
        {"name":"symbol","type":"string"},
        {"name":"price","type":"double"},
        {"name":"quantity","type":"double"},
        {"name":"timestamp","type":"long"}
      ]
    }
    '''

    # Read Kafka topic (batch)
    k = spark.read.format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "binance-trades") \
        .option("startingOffsets", "earliest") \
        .load()

    total_kafka = k.count()
    print(f"Total rows in Kafka: {total_kafka}")

    print("\n-- sample HEX (first 10)")
    k.selectExpr("hex(value) as hex").show(10, False)

    # produce cleaned value (removing Confluent envelope magic + schema id if present)
    # substring(value, 6, length(value)-5) removes first 5 bytes (1 magic + 4 schema id)
    k2 = k.selectExpr("value", "substring(value, 6, length(value)-5) as value_clean")

    print("\n-- sample HEX cleaned (first 10)")
    k2.selectExpr("hex(value_clean) as hex_clean").show(10, False)

    # parse the original value and cleaned value with PERMISSIVE mode
    parsed_orig_raw = k.select(
        from_avro(col("value"), avro_schema, {"mode": "PERMISSIVE"}).alias("d"),
        col("value")
    )

    parsed_clean_raw = k2.select(
        from_avro(col("value_clean"), avro_schema, {"mode": "PERMISSIVE"}).alias("d"),
        col("value_clean"),
        col("value")
    )

    print("\n-- schema parsed_orig (d.*)")
    try:
        parsed_orig_raw.select("d.*").printSchema()
    except Exception as e:
        print("schema orig print error:", e)

    print("\n-- schema parsed_clean (d.*)")
    try:
        parsed_clean_raw.select("d.*").printSchema()
    except Exception as e:
        print("schema clean print error:", e)

    print("\n-- first 10 parsed_orig rows (d.*)")
    parsed_orig_raw.select("d.*").show(10, False)

    print("\n-- first 10 parsed_clean rows (d.*)")
    parsed_clean_raw.select("d.*").show(10, False)

    # counts of non-null timestamps (orig / clean)
    try:
        orig_non_null = parsed_orig_raw.filter(col("d.timestamp").isNotNull()).count()
    except Exception:
        orig_non_null = None
    try:
        clean_non_null = parsed_clean_raw.filter(col("d.timestamp").isNotNull()).count()
    except Exception:
        clean_non_null = None

    print("\n-- counts of non-null timestamps")
    print("orig non-null ts:", orig_non_null)
    print("clean non-null ts:", clean_non_null)

    # quick health on symbol presence in cleaned parse
    try:
        clean_non_null_symbol = parsed_clean_raw.filter(col("d.symbol").isNotNull()).count()
    except Exception:
        clean_non_null_symbol = None
    print("clean non-null symbol:", clean_non_null_symbol)

    # Add counts for non-null price in clean
    try:
        clean_non_null_price = parsed_clean_raw.filter(col("d.price").isNotNull()).count()
    except Exception:
        clean_non_null_price = None
    print("\n-- counts of non-null price in parsed_clean")
    print("clean non-null price:", clean_non_null_price)

    if clean_non_null_price < total_kafka:
        print("Sample rows with null price in clean (hex_clean, symbol, quantity, timestamp):")
        parsed_clean_raw.filter(col("d.price").isNull()).selectExpr(
            "hex(value_clean) as hex_clean",
            "d.symbol",
            "d.quantity",
            "d.timestamp"
        ).show(10, False)

    # --- build DataFrames with flattened columns for easier checks ---
    parsed_orig = parsed_orig_raw.select(
        col("d.symbol").alias("symbol"),
        col("d.price").cast("double").alias("price"),
        col("d.quantity").cast("double").alias("quantity"),
        col("d.timestamp").cast("double").alias("timestamp_raw"),
        col("value").alias("value_orig")
    )

    parsed_clean = parsed_clean_raw.select(
        col("d.symbol").alias("symbol"),
        col("d.price").cast("double").alias("price"),
        col("d.quantity").cast("double").alias("quantity"),
        col("d.timestamp").cast("double").alias("timestamp_raw"),
        col("value_clean").alias("value_clean"),
        col("value").alias("value_orig")
    )

    # compute event_time via heuristic for both parsed_clean and parsed_orig
    parsed_clean = parsed_clean.withColumn("event_time", make_event_time_from_ts(col("timestamp_raw")))
    parsed_orig = parsed_orig.withColumn("event_time", make_event_time_from_ts(col("timestamp_raw")))

    print("\n-- parsed_clean sample with computed event_time (first 10 rows)")
    parsed_clean.select("symbol", "price", "quantity", "timestamp_raw", "event_time").show(10, False)

    print("\n-- parsed_orig sample with computed event_time (first 10 rows)")
    parsed_orig.select("symbol", "price", "quantity", "timestamp_raw", "event_time").show(10, False)

    # stats: total / event_time non-null / min/max event_time / min/max timestamp_raw
    def show_stats(df, name):
        total = df.count()
        with_event = df.filter(col("event_time").isNotNull()).count()
        min_ts = df.selectExpr("min(timestamp_raw) as min_ts").collect()[0]["min_ts"]
        max_ts = df.selectExpr("max(timestamp_raw) as max_ts").collect()[0]["max_ts"]
        min_evt = df.selectExpr("min(event_time) as min_evt").collect()[0]["min_evt"]
        max_evt = df.selectExpr("max(event_time) as max_evt").collect()[0]["max_evt"]
        print(f"\n-- STATS ({name})")
        print(f"total={total}, with_event_time={with_event}")
        print(f"timestamp_raw min={min_ts}, max={max_ts}")
        print(f"event_time min={min_evt}, max={max_evt}")

    show_stats(parsed_clean, "parsed_clean")
    show_stats(parsed_orig, "parsed_orig")

    # show some examples of rows that DID NOT parse event_time (for cleaned)
    null_event_clean_count = parsed_clean.filter(col("event_time").isNull()).count()
    print(f"\nparsed_clean: rows without event_time = {null_event_clean_count}")
    if null_event_clean_count > 0:
        print("Sample hex of value_clean / original value for rows without event_time (up to 10):")
        parsed_clean.filter(col("event_time").isNull()).selectExpr(
            "hex(value_clean) as hex_clean",
            "hex(value_orig) as hex_orig",
            "timestamp_raw",
            "symbol"
        ).show(10, False)

    # show some examples of rows that DID parse event_time (clean)
    ok_event_clean = parsed_clean.filter(col("event_time").isNotNull()).count()
    print(f"\nparsed_clean: rows WITH event_time = {ok_event_clean}")
    if ok_event_clean > 0:
        print("Sample rows with event_time (up to 10):")
        parsed_clean.filter(col("event_time").isNotNull()).select(
            "symbol", "price", "quantity", "timestamp_raw", "event_time"
        ).show(10, False)

    # Optionally, try to show correlation between clean vs orig parsing for the same message:
    # join on hex(value) to compare d_orig vs d_clean for the same message bytes
    try:
        joined = parsed_clean.alias("c").join(parsed_orig.alias("o"), col("c.value_orig") == col("o.value_orig"), how="inner")
        print("\n-- sample compare between clean vs orig parsing (matched by raw bytes)")
        joined.selectExpr(
            "hex(c.value_clean) as hex_clean",
            "hex(c.value_orig) as hex_orig",
            "c.symbol as sym_c", "o.symbol as sym_o",
            "c.timestamp_raw as ts_c", "o.timestamp_raw as ts_o",
            "c.event_time as evt_c", "o.event_time as evt_o"
        ).show(10, False)
    except Exception as e:
        print("Could not perform join compare:", e)

    spark.stop()

if __name__ == "__main__":
    main()