from pyspark.sql import SparkSession
from pyspark.sql.avro.functions import from_avro
from pyspark.sql.functions import (
    col, to_timestamp, window, current_date,
    first, last, max as spark_max, min as spark_min, sum as spark_sum
)
from pyspark.sql.types import DoubleType
from pathlib import Path

# ============================================================
# 1. --- Schema Avro (lembrando: Spark 4 NÃO inclui Avro built-in)
# ============================================================
schema_path = Path("/opt/spark/schemas/trade.avsc")
if not schema_path.exists():
    raise FileNotFoundError(f"Schema Avro não encontrado: {schema_path}")

avro_schema = schema_path.read_text(encoding="utf-8")
avro_options = {"mode": "PERMISSIVE"}


# ============================================================
# 2. --- Spark Session com Delta Lake 4.0.0
# ============================================================
spark = (
    SparkSession.builder
    .appName("streaming")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("fs.s3a.connection.establish.timeout", "30000")  # 30s
    .config("fs.s3a.threads.keepalivetime", "60000")         # 60s
    .config("hadoop.service.shutdown.timeout", "30000")      # 30s
    .config("fs.s3a.connection.timeout", "200000")           # 200s
    .config("fs.s3a.assume.role.session.duration", "3600000")  # 1 hora
    .config("fs.s3a.connection.timeout", "900000")
    .config("fs.s3a.retry.throttle.interval", "100")
    .config("fs.s3a.multipart.purge.age" , "86400000")  # 1 dia
    .config("fs.s3a.threads.keepalivetime","60000") #60s
    .config("fs.s3a.connection.ttl", "300000")

    # Delta Lake 4.0.0 (obrigatório para Spark 4.x)
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")

    .getOrCreate()
)

spark.sparkContext.setLogLevel("INFO")


# ============================================================
# 3. --- Kafka Stream
# ============================================================
df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "binance-trades")
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
)

# ============================================================
# 4. --- AVRO → DataFrame
# ============================================================
trade_df = (
    df.select(from_avro(col("value"), avro_schema, avro_options).alias("trade"))
      .select(
          col("trade.symbol").cast("string").alias("symbol"),
          col("trade.price").cast("double").alias("price"),
          col("trade.quantity").cast("double").alias("quantity"),
          col("trade.timestamp").cast("long").alias("ts_millis")
      )
)

# Converte de epoch_millis → timestamp real
trade_df = trade_df.withColumn("timestamp", to_timestamp(col("ts_millis") / 1000))


# ============================================================
# 5. --- BRONZE - Append
# ============================================================
bronze_output = (
    trade_df
    .withColumn("ingestion_date", current_date())
    .writeStream
    .format("delta")
    .option("checkpointLocation", "s3a://bronze/_checkpoints/trades")
    .partitionBy("ingestion_date")
    .outputMode("append")
    .trigger(processingTime="30 seconds")
    .start("s3a://bronze/trades")
)


# ============================================================
# 6. --- SILVER (OHLCV 1 min)
# ============================================================
ohlcv = (
    trade_df
    .withWatermark("timestamp", "10 minutes")
    .groupBy(
        window(col("timestamp"), "1 minute"),
        col("symbol")
    )
    .agg(
        first("price").alias("open"),
        spark_max("price").alias("high"),
        spark_min("price").alias("low"),
        last("price").alias("close"),
        spark_sum(col("price") * col("quantity")).cast(DoubleType()).alias("volume")
    )
    .withColumn("window_start", col("window.start"))
)

silver_output = (
    ohlcv
    .writeStream
    .format("delta")
    .option("checkpointLocation", "s3a://silver/_checkpoints/ohlcv_1min")
    .outputMode("complete")
    .trigger(processingTime="30 seconds")
    .start("s3a://silver/ohlcv_1min")
)

# ============================================================
# 7. --- Aguarda
# ============================================================
#spark.streams.awaitAnyTermination()
