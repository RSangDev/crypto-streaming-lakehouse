from pyspark.sql import SparkSession
from pyspark.sql.avro.functions import from_avro
from pyspark.sql.functions import (
    col, to_timestamp, window, current_date,
    first, last, max as spark_max, min as spark_min, sum as spark_sum
)
from pathlib import Path

# --- Schema Avro
schema_path = Path("/opt/spark/schemas/trade.avsc")
if not schema_path.exists():
    raise FileNotFoundError(f"Schema Avro não encontrado: {schema_path}")

avro_schema = schema_path.read_text(encoding="utf-8")
avro_options = {"mode": "PERMISSIVE"}

# --- Spark Session
# IMPORTANT:
#  - Não use wildcard "/opt/external-jars/*": o Spark via spark-submit/airflow não resolve isso.
#  - Passe os JARs explicitamente nos confs (ou via --jars no spark-submit). Aqui definimos explicitamente.
spark = (
    SparkSession.builder
    .appName("streaming")
    .config("spark.jars", ",".join([
        "file:///opt/external-jars/delta-core_2.12-2.4.0.jar",
        "file:///opt/external-jars/delta-storage-2.4.0.jar",
        "file:///opt/external-jars/hadoop-aws-3.3.4.jar",
        "file:///opt/external-jars/hadoop-common-3.3.4.jar",
        "file:///opt/external-jars/aws-java-sdk-bundle-1.12.262.jar",
        "file:///opt/external-jars/spark-sql-kafka-0-10_2.12-3.5.3.jar",
        "file:///opt/external-jars/kafka-clients-3.3.1.jar",
        "file:///opt/external-jars/spark-avro_2.12-3.5.3.jar",
    ]))
    # deixe o master/via spark-submit; Airflow SparkSubmit passará o master
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

# --- Kafka (stream)
df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "binance-trades")
    .option("startingOffsets", "latest")
    .load()
)

# --- Avro -> columns
trade_df = df.select(
    from_avro(col("value"), avro_schema, avro_options).alias("trade")
).select("trade.*")

trade_df = trade_df.withColumn("timestamp", to_timestamp(col("timestamp")))

# --- Bronze
bronze_stream = (
    trade_df
    .withColumn("ingestion_date", current_date())
    .writeStream
    .format("delta")
    .option("checkpointLocation", "s3a://bronze/_checkpoints/trades")
    .partitionBy("ingestion_date")
    .outputMode("append")
    .start("s3a://bronze/trades")
)

# --- Silver (OHLCV 1min)
silver_agg = (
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
        spark_sum((col("price").cast("double") * col("quantity").cast("double"))).alias("volume")
    )
    .withColumn("window_start", col("window").getItem("start"))
)

silver_stream = (
    silver_agg
    .writeStream
    .format("delta")
    .option("checkpointLocation", "s3a://silver/_checkpoints/ohlcv_1min")
    .outputMode("complete")
    .start("s3a://silver/ohlcv_1min")
)

spark.streams.awaitAnyTermination()
