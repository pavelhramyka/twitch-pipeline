"""Общий код Spark-задач: настройки MinIO из окружения и создание SparkSession с доступом к S3A.

Намеренно не зависит от src/ (pipeline_connections.py): Spark-задачи запускаются и в контейнере Airflow,
и вручную в контейнере spark, где смонтирована только эта папка и неизвестно, есть ли boto3 и python-dotenv.
Переменные окружения читаются без load_dotenv: их задаёт docker compose.
"""
from __future__ import annotations  # аннотации вида dict | None работают и на старых версиях Python

import os

from pyspark.sql import SparkSession

# Значение по умолчанию то же, что в src/pipeline_connections.py: имя бакета можно задать переменной MINIO_BUCKET.
BUCKET = os.environ.get("MINIO_BUCKET", "twitch-data")


def s3a(path: str) -> str:
    return f"s3a://{BUCKET}/{path}"


def create_spark_session(app_name: str, extra_conf: dict | None = None) -> SparkSession:
    conf = {
        # Spark всегда работает в контейнере, поэтому адрес по умолчанию внутри сети compose (в src/ по умолчанию localhost)
        "spark.hadoop.fs.s3a.endpoint": os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
        "spark.hadoop.fs.s3a.access.key": os.environ["MINIO_ROOT_USER"],
        "spark.hadoop.fs.s3a.secret.key": os.environ["MINIO_ROOT_PASSWORD"],
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
    }
    conf.update(extra_conf or {})

    builder = SparkSession.builder.appName(app_name)
    for key, value in conf.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
