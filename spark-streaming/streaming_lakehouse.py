import time
import sys
from delta.tables import DeltaTable

from pyspark.sql.types import *
from pyspark.sql import SparkSession
from pyspark.sql.utils import AnalysisException

from jobs.bronze_streaming import run_bronze
from jobs.silver_batch import run_silver

BRONZE_PATH = "s3a://bronze/trades"

spark = (
    SparkSession.builder
    .appName("streaming-lakehouse")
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
    .config("fs.s3a.retry.throttle.interval", "100")
    .config("fs.s3a.multipart.purge.age" , "86400000")  # 1 dia
    .config("fs.s3a.connection.ttl", "300000")
    # Delta Lake 4.0.0
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")

    .getOrCreate()
)

# Debug: Print todas as configs fs.s3a para identificar valores inválidos (ex.: com "s")
print("Debug: Configs fs.s3a:")
configs = spark.sparkContext.getConf().getAll()  # Usa SparkConf.getAll(), retorna list of tuples
for conf in configs:
    k, v = conf  # Desempacota tuple
    if "fs.s3a" in k:
        print(f"{k}: {v}")

spark.sparkContext.setLogLevel("INFO")

# Define schema matching your to_write in bronze (adjust if needed)
bronze_schema = StructType([
    StructField("symbol", StringType()),
    StructField("price_raw", DoubleType()),
    StructField("price_norm", DoubleType()),
    StructField("quantity", DoubleType()),
    StructField("timestamp_ms", DoubleType()),
    StructField("event_time", TimestampType()),
    StructField("ingestion_date", DateType())
])

print("Initializing Bronze Delta table if not exists...")
DeltaTable.createIfNotExists(spark) \
    .location(BRONZE_PATH) \
    .addColumns(bronze_schema) \
    .partitionedBy("ingestion_date", "symbol") \
    .execute()
print("Bronze Delta initialized")

# -------------------------------------------------
# 1. Start Bronze (streaming)
# -------------------------------------------------
print("🚀 Starting Bronze streaming...")
bronze_query = run_bronze(spark)

# -------------------------------------------------
# 2. Wait for Bronze Delta table
# -------------------------------------------------
print("⏳ Waiting for Bronze Delta table...")

timeout = 600
start = time.time()

while time.time() - start < timeout:
    try:
        spark.read.format("delta").load(BRONZE_PATH)
        print("✅ Bronze Delta is available")
        break
    except AnalysisException:
        print("⏳ Bronze not ready yet...")
        time.sleep(5)
else:
    print("❌ Timeout waiting for Bronze")
    sys.exit(1)

# -------------------------------------------------
# 3. Run Silver
# -------------------------------------------------
print("⚙️ Running Silver batch...")
run_silver(spark)
print("✅ Silver batch completed")

print("🎉 Pipeline finished successfully")

bronze_query.awaitTermination()