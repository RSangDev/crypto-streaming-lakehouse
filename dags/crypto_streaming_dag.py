from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from datetime import datetime

with DAG(
    "crypto_streaming_dag",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
) as dag:

    run_streaming = SparkSubmitOperator(
        task_id="run_streaming",

        # Caminho do job dentro do container
        application="/opt/spark/jobs/streaming_lakehouse.py",

        # Conexão configurada no Airflow UI
        conn_id="spark_local",

        name="crypto_streaming_job",
        verbose=True,

        # IMPORTANTE: master definido via conf
        conf={
            "spark.master": "spark://spark-master:7077",

            # Delta Lake
            "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
            "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",

            # JARs necessários
            "spark.jars": ",".join([
                "file:///opt/external-jars/delta-core_2.12-2.4.0.jar",
                "file:///opt/external-jars/delta-storage-2.4.0.jar",
                "file:///opt/external-jars/hadoop-aws-3.3.4.jar",
                "file:///opt/external-jars/hadoop-common-3.3.4.jar",
                "file:///opt/external-jars/aws-java-sdk-bundle-1.12.262.jar",
                "file:///opt/external-jars/spark-sql-kafka-0-10_2.12-3.5.3.jar",
                "file:///opt/external-jars/kafka-clients-3.3.1.jar",
                "file:///opt/external-jars/spark-avro_2.12-3.5.3.jar",
            ]),

            # MinIO
            "spark.hadoop.fs.s3a.access.key": "minioadmin",
            "spark.hadoop.fs.s3a.secret.key": "minioadmin",
            "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
            "spark.hadoop.fs.s3a.path.style.access": "true",
            "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        },

        # Recursos
        executor_cores=2,
        executor_memory="2g",
        driver_memory="1g",
    )
