"""Общий код скриптов в src/: настройки из окружения, токен Twitch, клиенты MinIO (S3) и ClickHouse.

Скрипты запускаются по пути (python /opt/airflow/src/x.py), поэтому каталог src попадает в sys.path,
и этот файл импортируется как обычный соседний модуль.
"""
import os
import time

import boto3
import requests
from dotenv import load_dotenv

# Локально читает .env из корня проекта. В контейнерах переменные задаёт docker compose, .env там нет.
load_dotenv()

CLIENT_ID = os.getenv("TWITCH_CLIENT_ID")
CLIENT_SECRET = os.getenv("TWITCH_CLIENT_SECRET")

BUCKET = os.getenv("MINIO_BUCKET", "twitch-data")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_USER = os.getenv("MINIO_ROOT_USER")
MINIO_PASSWORD = os.getenv("MINIO_ROOT_PASSWORD")

CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "localhost")
CLICKHOUSE_PORT = 8123
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD")


def get_token() -> str:
    """Токен доступа. Повторяем при сетевых сбоях, 429 и 5xx; на 4xx (неверные ключи) падаем сразу."""
    for attempt in range(3):
        wait = 2 ** attempt
        try:
            resp = requests.post(
                "https://id.twitch.tv/oauth2/token",
                data={
                    "client_id": CLIENT_ID,
                    "client_secret": CLIENT_SECRET,
                    "grant_type": "client_credentials",
                },
                timeout=10,
            )
        except requests.exceptions.RequestException as e:
            print(f"  token request failed: {e}; retry in {wait} s")
            time.sleep(wait)
            continue

        if resp.status_code == 429 or resp.status_code >= 500:
            print(f"  token request status {resp.status_code}; retry in {wait} s")
            time.sleep(wait)
            continue

        resp.raise_for_status()
        return resp.json()["access_token"]

    raise RuntimeError("Twitch token request failed after 3 attempts")


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_USER,
        aws_secret_access_key=MINIO_PASSWORD,
        region_name="us-east-1",  # MinIO регион не использует, но boto3 его требует
    )


def clickhouse_client():
    import clickhouse_connect

    return clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        username=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
    )
