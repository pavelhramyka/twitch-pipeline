"""Ежедневный сбор атрибутов каналов (Twitch Get Users) -> raw/user_information/dt=.../part_NNNNN.json (MinIO).

В raw кладётся ответ Twitch как есть и список запрошенных id. Канал, которого нет в ответе
с кодом 200, считается недоступным (это определяет загрузчик). Пачка, на которую не пришёл
ответ 200, в raw НЕ пишется: её каналы получат запись при следующем запуске (сбой не равен "недоступен").
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone

import boto3
import requests

from ingest_streams import BUCKET, CLIENT_ID, MINIO_ENDPOINT, MINIO_PASSWORD, MINIO_USER, get_token

URL = "https://api.twitch.tv/helix/users"
BATCH = 100       # Get Users принимает до 100 id за запрос
CHUNK_IDS = 2000  # 20 пачек в одной части (файле) raw


class State:
    """Токен приложения и простое уважение к общему лимиту Twitch."""

    def __init__(self, reserve: int):
        self.token = get_token()
        self.refreshed = False
        self.reserve = reserve
        self.remaining = None
        self.pauses = 0

    def headers(self) -> dict:
        return {"Client-Id": CLIENT_ID, "Authorization": f"Bearer {self.token}"}

    def refresh(self) -> None:
        if self.refreshed:
            raise RuntimeError("Twitch: 401 после обновления токена")
        self.token = get_token()
        self.refreshed = True

    def pace(self) -> None:
        """Небольшая пауза между запросами; если в корзине мало очков, ждём."""
        time.sleep(0.1)
        if self.remaining is not None and self.remaining < self.reserve:
            self.pauses += 1
            time.sleep(2)
            self.remaining = None  # значение обновится по следующему ответу

    def note(self, resp) -> None:
        value = resp.headers.get("Ratelimit-Remaining")
        self.remaining = int(value) if value is not None else None

    def wait_after_429(self, resp) -> None:
        wait = 2.0
        reset = resp.headers.get("Ratelimit-Reset")
        if reset is not None:
            try:
                wait = min(max(int(reset) - time.time(), 1.0), 30.0)  # формат Reset не проверен: зажимаем 1..30 с
            except ValueError:
                pass
        self.pauses += 1
        time.sleep(wait)


def fetch(ids: list[str], st: State) -> tuple[list[dict], list[str]]:
    """Возвращает (удачные пачки, id, которые получить не удалось). При коде 400 пачка делится пополам."""
    for attempt in range(4):
        st.pace()
        try:
            resp = requests.get(URL, headers=st.headers(), params=[("id", i) for i in ids], timeout=15)
        except requests.RequestException:
            time.sleep(2 ** attempt)
            continue
        st.note(resp)
        if resp.status_code == 200:
            return [{"requested": ids, "response": resp.json()}], []
        if resp.status_code == 401:
            st.refresh()
            continue
        if resp.status_code == 429:
            st.wait_after_429(resp)
            continue
        if resp.status_code >= 500:
            time.sleep(2 ** attempt)
            continue
        if resp.status_code == 400:
            if len(ids) == 1:
                print(f"  некорректный id пропущен: {ids[0]}")
                return [], ids
            mid = len(ids) // 2
            ok_a, bad_a = fetch(ids[:mid], st)
            ok_b, bad_b = fetch(ids[mid:], st)
            return ok_a + ok_b, bad_a + bad_b
        return [], ids  # другой код 4xx: пропуск, не "недоступен"
    return [], ids


def get_user_ids(limit: int | None) -> list[str]:
    client = clickhouse_client()
    sql = "SELECT DISTINCT toString(user_id) AS u FROM twitch.stream_snapshots ORDER BY cityHash64(u)"
    if limit:
        sql += f" LIMIT {int(limit)}"
    return [r[0] for r in client.query(sql).result_rows]


def clickhouse_client():
    import clickhouse_connect

    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=8123,
        username=os.getenv("CLICKHOUSE_USER"),
        password=os.getenv("CLICKHOUSE_PASSWORD"),
    )


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_USER,
        aws_secret_access_key=MINIO_PASSWORD,
        region_name="us-east-1",
    )


def load_done(s3, prefix: str) -> tuple[set[str], int]:
    """id, на которые уже есть ответ 200, и число существующих частей."""
    done, parts = set(), 0
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            parts += 1
            body = json.loads(s3.get_object(Bucket=BUCKET, Key=obj["Key"])["Body"].read())
            for batch in body["batches"]:
                done.update(batch["requested"])
    return done, parts


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, help="тест: N каналов, пишем в raw/user_information_test/")
    ap.add_argument("--date", help="логическая дата YYYY-MM-DD (UTC), по умолчанию сегодня")
    ap.add_argument("--reserve", type=int, default=200, help="резерв очков общей корзины Twitch")
    args = ap.parse_args()

    dt = args.date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    root = "raw/user_information_test" if args.limit else "raw/user_information"
    prefix = f"{root}/dt={dt}/"

    s3 = s3_client()
    done, parts = load_done(s3, prefix)
    todo = [u for u in get_user_ids(args.limit) if u not in done]
    print(f"dt={dt}: уже собрано {len(done)}, осталось {len(todo)}, префикс {prefix}")

    st = State(args.reserve)
    failed_total = found_total = requested_total = 0
    t0 = time.time()

    for i in range(0, len(todo), CHUNK_IDS):
        chunk = todo[i : i + CHUNK_IDS]
        entries, failed = [], []
        for j in range(0, len(chunk), BATCH):
            ok, bad = fetch(chunk[j : j + BATCH], st)
            entries += ok
            failed += bad
        if entries:
            parts += 1
            payload = {
                "dt": dt,
                "collected_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "batches": entries,
            }
            key = f"{prefix}part_{parts:05d}.json"
            s3.put_object(
                Bucket=BUCKET, Key=key, ContentType="application/json",
                Body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            )
            requested = sum(len(e["requested"]) for e in entries)
            found = sum(len(e["response"].get("data", [])) for e in entries)
            requested_total += requested
            found_total += found
            print(f"  {key}: запрошено {requested}, найдено {found}, не получено {len(failed)}, {time.time() - t0:.0f} с")
        else:
            print(f"  часть без единого ответа 200, не получено {len(failed)}")
        failed_total += len(failed)

    print(
        f"Готово: запрошено {requested_total}, найдено {found_total}, не получено {failed_total}, "
        f"пауз {st.pauses}, {time.time() - t0:.0f} с"
    )
    if failed_total:
        sys.exit(1)  # Airflow повторит запуск, сбор продолжится с остатка


if __name__ == "__main__":
    main()
