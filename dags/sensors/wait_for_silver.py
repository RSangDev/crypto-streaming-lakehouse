import boto3
from airflow.utils.log.logging_mixin import LoggingMixin

log = LoggingMixin().log

def silver_exists():
    s3 = boto3.client(
        "s3",
        endpoint_url="http://minio:9000",
        aws_access_key_id="minioadmin",
        aws_secret_access_key="minioadmin",
    )

    resp = s3.list_objects_v2(
        Bucket="silver",
        Prefix="ohlcv_1min/_delta_log/",
        MaxKeys=1
    )

    if "Contents" in resp:
        log.info("✅ SILVER Delta inicializada")
        return True

    log.info("⏳ SILVER ainda não inicializada")
    return False
