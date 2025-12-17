from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from datetime import datetime

with DAG(
    dag_id="crypto_streaming_dag",
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,
    catchup=False,
) as dag:

    run = SparkSubmitOperator(
        task_id="run_streaming",
        application="/opt/spark/jobs/streaming_lakehouse.py",
        conn_id="spark_default",
        name="arrow-spark",

        spark_binary="/opt/spark/bin/spark-submit",  # 🔥 ESSENCIAL

        deploy_mode="client",   # 👈 ESSENCIAL






        # 🔥 AQUI É ONDE OS JARS DEVEM SER PASSADOS
        jars=",".join([
            "/opt/external-jars/delta-spark_2.13-4.0.0.jar",
            "/opt/external-jars/spark-sql-kafka-0-10_2.13-4.0.1.jar",
            "/opt/external-jars/spark-token-provider-kafka-0-10_2.13-4.0.1.jar",
            "/opt/external-jars/spark-avro_2.13-4.0.1.jar",
            "/opt/external-jars/aws-java-sdk-bundle-1.12.262.jar",
            "/opt/external-jars/hadoop-aws-3.3.6.jar",
            "/opt/external-jars/delta-storage-4.0.0.jar",

            "/opt/external-jars/kafka-clients-3.7.0.jar",
            "/opt/external-jars/commons-pool2-2.11.1.jar",
        ]),

        verbose=True,

        executor_cores=2,
        executor_memory="2g",
        driver_memory="2g",

        conf={
            "spark.driver.host": "airflow-webserver",
            "spark.driver.bindAddress": "0.0.0.0",

            "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
            "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",

            # S3 configs
            "spark.hadoop.fs.s3a.access.key": "minioadmin",
            "spark.hadoop.fs.s3a.secret.key": "minioadmin",
            "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
            "spark.hadoop.fs.s3a.path.style.access": True,
            "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
            "spark.hadoop.fs.s3a.connection.ssl.enabled": False,
        },
    )
