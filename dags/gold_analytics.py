# ==============================
# dags/gold_analytics_dag.py
# ==============================
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from airflow.sensors.python import PythonSensor

# Importa a função do sensor
from sensors.wait_for_silver import silver_exists

# Função para rodar o gold job diretamente via PySpark
def run_gold_ohlcv_5min(**kwargs):
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import (
        col, window, first, last, max as spark_max, min as spark_min, sum as spark_sum,
        current_timestamp, expr
    )
    from pyspark.sql.utils import AnalysisException
    import sys
    

    # Spark Builder com master remoto e configs
    spark = (
        SparkSession.builder
        .appName("gold-ohlcv-5min")
        .master("spark://spark-master:7077")  # Remoto!
        .config("spark.executor.memory", "512m")
        .config("spark.executor.cores", "1")
        .config("spark.task.cpus", "1")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.connection.establish.timeout", "30000")
        .config("spark.hadoop.fs.s3a.connection.timeout", "200000")
        .config("spark.hadoop.fs.s3a.connection.ttl", "300000")
        .config("spark.hadoop.fs.s3a.threads.keepalivetime", "60000")
        .config("spark.hadoop.fs.s3a.multipart.purge.age", "86400000")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("INFO")

    silver_path = "s3a://silver/ohlcv_1min"
    gold_path = "s3a://gold/ohlcv_5min"

    try:
        silver_df = spark.read.format("delta").load(silver_path)

        if silver_df.rdd.isEmpty():
            raise RuntimeError("SILVER existe, mas está vazia.")

        # Incremental: Filtra dados novos
        try:
            last_processed = spark.read.format("delta").load(gold_path).select(spark_max("window_end")).collect()[0][0]
        except AnalysisException:
            last_processed = None

        if last_processed:
            silver_df = silver_df.filter(col("window_start") > last_processed)

        if silver_df.rdd.isEmpty():
            print("✅ Nenhum dado novo no silver. Encerrando job.")
            spark.stop()
            return

        # Aggregate 5min
        gold_df = (
            silver_df
            .groupBy(
                col("symbol"),
                window(col("window_start"), "5 minutes").alias("w")
            )
            .agg(
                first("open").alias("open"),
                spark_max("high").alias("high"),
                spark_min("low").alias("low"),
                last("close").alias("close"),
                spark_sum("volume").alias("volume")
            )
            .withColumn("window_start", col("w.start"))
            .withColumn("window_end", col("w.end"))
            .drop("w")
        )

        # Write Delta
        gold_df.write.format("delta").mode("append").partitionBy("symbol").save(gold_path)

        print("✅ GOLD 5min gerado com sucesso")

    except Exception as e:
        print(f"🔥 ERRO FATAL NO JOB GOLD: {e}")
        raise  # Propaga erro para Airflow marcar failed

    finally:
        spark.stop()

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="gold_analytics",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule_interval="*/5 * * * *",
    max_active_runs=1,
    concurrency=1,
    catchup=False,
    tags=["gold", "lakehouse"],
) as dag:

    wait_for_silver = PythonSensor(
        task_id="wait_for_silver",
        python_callable=silver_exists,
        poke_interval=30,
        timeout=600,
        mode="reschedule",
    )

    gold_ohlcv_5min = PythonOperator(
        task_id="gold_ohlcv_5min",
        python_callable=run_gold_ohlcv_5min,
        provide_context=True,
    )

    wait_for_silver >> gold_ohlcv_5min