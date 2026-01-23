# bronze_streaming.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, current_timestamp, to_date, from_unixtime, expr, coalesce,
    when, lit
)
from pyspark.sql.avro.functions import from_avro

def run_bronze(spark: SparkSession):
    bronze_path = "s3a://bronze/trades"
    checkpoint_path = "s3a://bronze/_checkpoints/trades"

    # Use non-union schema to match the actual data format (primitive types, no unions)
    reader_avro_schema = """
    {
      "type":"record","name":"TradeReader","fields":[
        {"name":"symbol","type":"string"},
        {"name":"price","type":"double"},
        {"name":"quantity","type":"double"},
        {"name":"timestamp","type":"long"}
      ]
    }
    """

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "binance-trades")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # keep kafka metadata and remove Confluent envelope (1 magic + 4 bytes schema id)
    with_clean = kafka_df.select(
        col("key"),
        col("value"),
        col("timestamp").alias("kafka_ts"),   # kafka message timestamp (epoch ms)
        expr("CASE WHEN length(value) > 5 THEN substring(value, 6, length(value)-5) ELSE NULL END").alias("value_clean"),
        col("topic"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset")
    )

    # parse avro (d_clean and d_orig will have primitive types since no unions)
    parsed = with_clean.select(
        from_avro(col("value_clean"), reader_avro_schema, {"mode":"PERMISSIVE"}).alias("d_clean"),
        from_avro(col("value"), reader_avro_schema, {"mode":"PERMISSIVE"}).alias("d_orig"),
        col("value"),
        col("value_clean"),
        col("kafka_partition"),
        col("kafka_offset"),
        col("kafka_ts")
    )

    # --- SAFE EXTRACTION EXPRESSIONS ---
    # Since no unions, fields are primitives - simplify to direct casts with coalesce

    # symbol -> string
    symbol_expr = coalesce(
        col("d_clean.symbol").cast("string"),
        col("d_orig.symbol").cast("string")
    ).alias("symbol")

    # price_raw -> double
    price_expr = coalesce(
        col("d_clean.price").cast("double"),
        col("d_orig.price").cast("double")
    ).alias("price_raw")

    # quantity_raw -> double
    quantity_expr = coalesce(
        col("d_clean.quantity").cast("double"),
        col("d_orig.quantity").cast("double")
    ).alias("quantity_raw")

    # timestamp_candidate -> double
    ts_expr = coalesce(
        col("d_clean.timestamp").cast("double"),
        col("d_orig.timestamp").cast("double"),
        col("kafka_ts").cast("double")
    ).alias("timestamp_candidate")

    # Apply extractions
    extracted = parsed.select(
        symbol_expr,
        price_expr,
        quantity_expr,
        ts_expr,
        col("value"),
        col("value_clean"),
        col("kafka_partition"),
        col("kafka_offset"),
        col("kafka_ts")
    ).withColumn("ingestion_date", to_date(current_timestamp())) \
     .withColumn("ingestion_ts", current_timestamp())

    # normalize quantity fallback
    processed = extracted.withColumn("quantity", when(col("quantity_raw").isNull(), lit(1.0)).otherwise(col("quantity_raw")))

    # price normalization heuristic
    processed = processed.withColumn(
        "price_norm",
        when(col("price_raw").isNull(), None)
        .when(col("price_raw") > lit(1e15), col("price_raw") / lit(1e12))
        .when(col("price_raw") > lit(1e12), col("price_raw") / lit(1e9))
        .when(col("price_raw") > lit(1e9), col("price_raw") / lit(1e8))
        .when(col("price_raw") > lit(1e6), col("price_raw") / lit(1e6))
        .otherwise(col("price_raw"))
    ).withColumn("price_norm", col("price_norm").cast("double"))

    # derive event_time from timestamp_candidate using magnitude heuristics (ns/us/ms/s)
    processed = processed.withColumn(
        "event_time",
        when(col("timestamp_candidate").isNull(), None)
        .when(col("timestamp_candidate") > lit(1e17), from_unixtime(col("timestamp_candidate") / lit(1e9)))
        .when(col("timestamp_candidate") > lit(1e14), from_unixtime(col("timestamp_candidate") / lit(1e6)))
        .when(col("timestamp_candidate") > lit(1e12), from_unixtime(col("timestamp_candidate") / lit(1e3)))
        .when(col("timestamp_candidate") > lit(1e9), from_unixtime(col("timestamp_candidate")))
        .otherwise(None)
    ).withColumn("event_time", col("event_time").cast("timestamp"))

    # final columns for streaming + foreachBatch
    final_df = processed.select(
        "symbol", "price_raw", "price_norm", "quantity", "timestamp_candidate", "event_time",
        "ingestion_date", "ingestion_ts", "kafka_partition", "kafka_offset", "value", "value_clean"
    )

    # foreachBatch: diagnostics + safe write
    def foreach_batch_log(batch_df, batch_id):
        print(f"--- foreachBatch {batch_id} start ---")
        try:
            batch_df = batch_df.persist()
            total = batch_df.count()
            with_event = batch_df.filter(col("event_time").isNotNull()).count()
            with_price = batch_df.filter(col("price_norm").isNotNull()).count()
            print(f"batch rows={total}, rows with event_time={with_event}, rows with price_norm={with_price}")

            # Show problematic rows without event_time
            if with_event < total:
                print("Sample rows without event_time (hex_clean / hex_orig / timestamp_candidate / kafka_partition / kafka_offset):")
                batch_df.filter(col("event_time").isNull()) \
                    .selectExpr("hex(value_clean) as hex_clean", "hex(value) as hex_orig", "timestamp_candidate", "kafka_partition", "kafka_offset") \
                    .show(10, False)

            # Show problematic rows without price
            if with_price < total:
                print("Sample rows without price_norm (hex_clean / symbol / price_raw / kafka_offset):")
                batch_df.filter(col("price_norm").isNull()) \
                    .selectExpr("hex(value_clean) as hex_clean", "symbol", "price_raw", "kafka_offset") \
                    .show(10, False)

            # Filter to write only rows with valid price and event_time (to ensure OHLCV quality downstream)
            to_write = batch_df.filter(col("price_norm").isNotNull() & col("event_time").isNotNull()).select(
                "symbol",
                "price_raw",
                "price_norm",
                "quantity",
                col("timestamp_candidate").alias("timestamp_ms"),
                col("event_time"),
                "ingestion_date"
            )

            write_count = to_write.count()
            if write_count > 0:
                to_write.write.format("delta") \
                    .mode("append") \
                    .option("mergeSchema", "true") \
                    .partitionBy("ingestion_date", "symbol") \
                    .save(bronze_path)
                print(f"wrote {write_count} valid rows to {bronze_path}")
            else:
                print("no valid rows to write for this batch")
        except Exception as e:
            print("ERROR in foreachBatch:", repr(e))
        finally:
            try:
                batch_df.unpersist()
            except Exception:
                pass
        print(f"--- foreachBatch {batch_id} end ---")

    query = final_df.writeStream \
        .outputMode("append") \
        .foreachBatch(foreach_batch_log) \
        .option("checkpointLocation", checkpoint_path) \
        .start()

    print("Bronze stream started. Checkpoint:", checkpoint_path)
    return query


if __name__ == "__main__":
    spark = (
        SparkSession.builder
        .appName("bronze_streaming")
        # ajuste S3/MinIO conforme seu ambiente
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        # valores numéricos onde o Hadoop espera inteiros (ms)
        .config("fs.s3a.connection.establish.timeout", "30000")
        .config("fs.s3a.connection.timeout", "200000")
        .config("fs.s3a.threads.keepalivetime", "60000")
        .config("fs.s3a.multipart.purge.age", "86400000")
        .config("fs.s3a.connection.ttl", "300000")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("INFO")
    q = run_bronze(spark)
    spark.streams.awaitAnyTermination()