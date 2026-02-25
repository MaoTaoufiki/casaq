from pathlib import Path
from datetime import datetime, timedelta

MINIO_ENDPOINT = "http://localhost:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"

CATALOG = "iceberg"
WAREHOUSE = "s3a://warehouse"
BUCKET_RAW = "raw"
RAW_PATH = f"s3a://{BUCKET_RAW}/stock_prices/"


_JARS_DIR = Path(__file__).parent / "jars"
JAR_PATH = ",".join(
    [
        str(_JARS_DIR / "iceberg-spark-runtime-3.5_2.12-1.5.2.jar"),
        str(_JARS_DIR / "hadoop-aws-3.3.4.jar"),
        str(_JARS_DIR / "aws-java-sdk-bundle-1.12.262.jar"),
    ]
)

RETENTION_DAYS = 30
BUFFER_DAYS = 250


def retention_cutoff() -> str:
    return (datetime.now() - timedelta(days=RETENTION_DAYS)).strftime("%Y-%m-%d")


def buffer_cutoff() -> str:
    return (datetime.now() - timedelta(days=BUFFER_DAYS)).strftime("%Y-%m-%d")
