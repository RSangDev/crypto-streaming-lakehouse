#!/usr/bin/env python3
# gold_ohlcv_5min.py — agregador defensivo (5m OHLCV) compatível com silver variado

import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_unixtime, expr, when, lit, coalesce, to_timestamp
)
from pyspark.sql.utils import AnalysisException as AE

from pyspark.sql.functions import min as spark_min, max as spark_max, sum as spark_sum
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number
from delta.tables import DeltaTable

# ----------------- Configurações Spark (ajuste endpoint/credenciais se necessário) -----------------
spark = (
    SparkSession.builder
    .appName("gold-ohlcv-5min")
    # S3 / MinIO (se necessário)
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    # use valores numéricos onde o hadoop espera números (ms)
    .config("fs.s3a.connection.establish.timeout", "30000")
    .config("fs.s3a.connection.timeout", "200000")
    .config("fs.s3a.threads.keepalivetime", "60000")
    .config("fs.s3a.multipart.purge.age", "86400000")
    .config("fs.s3a.connection.ttl", "300000")

     .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    )
    # Delta
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("INFO")

# também assegure no hadoop conf (garante override)
hconf = spark.sparkContext._jsc.hadoopConfiguration()
hconf.set("fs.s3a.connection.establish.timeout", "30000")
hconf.set("fs.s3a.connection.timeout", "200000")
hconf.set("fs.s3a.threads.keepalivetime", "60000")
hconf.set("fs.s3a.multipart.purge.age", "86400000")
hconf.set("fs.s3a.connection.ttl", "300000")
hconf.set("fs.s3a.aws.credentials.provider",
          "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")


silver_path = "s3a://silver/ohlcv_1min"   # <-- use exatamente esse
gold_path = "s3a://gold/ohlcv_5min"

# Inicializa a tabela Delta no Gold se não existir (schema baseado no seu output)
print("Inicializando Gold Delta table se não existir...")
DeltaTable.createIfNotExists(spark) \
    .location(gold_path) \
    .addColumn("window_start", "TIMESTAMP") \
    .addColumn("window_end", "TIMESTAMP") \
    .addColumn("symbol", "STRING") \
    .addColumn("open", "DOUBLE") \
    .addColumn("high", "DOUBLE") \
    .addColumn("low", "DOUBLE") \
    .addColumn("close", "DOUBLE") \
    .addColumn("volume", "DOUBLE") \
    .addColumn("vwap", "DOUBLE") \
    .partitionedBy("symbol") \
    .execute()
print("Gold Delta inicializado")

# ----------------- Ler silver (Delta) defensivamente -----------------
try:
    silver = spark.read.format("delta").load(silver_path)
    print("ℹ️ total rows in silver:", silver.count())

except AE as e:
    # path não existe -> nada a agregar (primeira execução)
    print("🔥 ERRO AO LER silver (provavelmente path ausente):", e)
    spark.stop()
    sys.exit(0)
except Exception as e:
    print("🔥 ERRO AO LER silver (fatal):", repr(e))
    spark.stop()
    sys.exit(1)

print("ℹ️ silver schema:")
silver.printSchema()

# ----------------- Derivar event_time do Silver (use window_start como proxy) -----------------
if "window_start" in silver.columns:
    silver = silver.withColumn("event_time", col("window_start").cast("timestamp"))
else:
    print("🔥 ERRO: Coluna 'window_start' não encontrada no Silver.")
    spark.stop()
    sys.exit(0)

# Verificações rápidas
total_rows = silver.count()
valid_ts_count = silver.filter(col("event_time").isNotNull()).count()
print(f"ℹ️ total rows in silver: {total_rows}, rows with event_time: {valid_ts_count}")

if valid_ts_count == 0:
    print("🔥 ERRO: event_time vazio para todos os registros. Nada a agregar no Gold.")
    spark.stop()
    sys.exit(0)

# ----------------- Preparar colunas numéricas -----------------
# Silver já tem open/high/low/close/volume/vwap — use diretamente
required_cols = ["open", "high", "low", "close", "volume"]
missing = [c for c in required_cols if c not in silver.columns]
if missing:
    print(f"🔥 ERRO: Colunas faltando no Silver: {missing}")
    spark.stop()
    sys.exit(1)

# Use open/high/low/close como proxy para price_norm (para agregação)
silver = silver.withColumn("price_norm", col("close").cast("double"))  # Ou média de OHLC se preferir
silver = silver.withColumn("quantity", col("volume").cast("double"))  # Volume como proxy para quantity agregada

# ----------------- Incremental behavior -----------------
last_processed = None
try:
    gold_prev = spark.read.format("delta").load(gold_path)
    if "window_end" in gold_prev.columns:
        last_processed = gold_prev.select(spark_max(col("window_end")).alias("last")).collect()[0]["last"]
        print("ℹ️ Último window_end processed (gold):", last_processed)
except AE:
    print("ℹ️ Gold não existe ainda (primeira execução).")
except Exception as e:
    print("⚠️ Não foi possível ler gold anterior (continuamos full):", e)

if last_processed:
    silver = silver.filter(col("window_start") > last_processed)
    remaining = silver.count()
    print(f"ℹ️ Após filtro incremental restam {remaining} linhas.")

if silver.rdd.isEmpty():
    print("ℹ️ silver está vazio / sem rows novas. Nada a agregar.")
    spark.stop()
    sys.exit(0)

# ----------------- Agregação 5 minutos a partir de 1min candles -----------------
# window start epoch seconds (multiple of 300s para 5min)
silver = silver.withColumn("epoch_s", col("event_time").cast("long"))
silver = silver.withColumn("window_start_ts", ((col("epoch_s") / 300).cast("long") * 300))
silver = silver.withColumn("window_start", from_unixtime(col("window_start_ts")).cast("timestamp"))
silver = silver.withColumn("window_end", expr("window_start + interval 5 minutes"))

w_asc = Window.partitionBy("symbol", "window_start").orderBy(col("event_time").asc())
w_desc = Window.partitionBy("symbol", "window_start").orderBy(col("event_time").desc())

silver = silver.withColumn("rn_asc", row_number().over(w_asc)).withColumn("rn_desc", row_number().over(w_desc))

agg = silver.groupBy("symbol", "window_start", "window_end").agg(
    spark_min(col("low")).alias("low"),
    spark_max(col("high")).alias("high"),
    spark_sum(col("volume")).alias("volume"),
    spark_sum(col("notional")).alias("vwap_x_qty"),
    spark_max( when(col("rn_asc") == 1, col("open")) ).alias("open"),
    spark_max( when(col("rn_desc") == 1, col("close")) ).alias("close")
)

gold_df = agg.withColumn("vwap", when(col("volume") > lit(0), (col("vwap_x_qty") / col("volume"))).otherwise(lit(None))).select(
    "symbol", "window_start", "window_end", "open", "high", "low", "close", "volume", "vwap"
)

print("ℹ️ Preview aggregated (up to 20 rows):")
gold_df.show(20, truncate=False)

# ----------------- Write GOLD to Delta
try:
    gold_df.write.format("delta").mode("append").partitionBy("symbol").save(gold_path)
    print("✅ GOLD OHLCV 5min gerado corretamente em:", gold_path)
except Exception as e:
    print("🔥 ERRO ao escrever GOLD:", repr(e))
    spark.stop()
    sys.exit(1)

spark.stop()
sys.exit(0)