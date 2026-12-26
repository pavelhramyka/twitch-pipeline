"""raw/user_information/dt=.../part_*.json (MinIO) -> twitch.user_information (ClickHouse).

Журнал изменений (append-only). Для каждого канала из raw строится "наблюдение":
  найден        -> (True, display_name, type_of_user, broadcaster_type, created_at)
  не найден     -> (False, None, None, None, None)
Строка добавляется, только если наблюдение отличается от ПОСЛЕДНЕЙ строки канала (или строки ещё нет).
Ничего не обновляется и не удаляется. Повторный запуск за тот же день вставляет 0 строк.
"""
import argparse
import json
import os
import sys
from collections import Counter
from datetime import datetime, timezone

import boto3
import clickhouse_connect

from ingest_streams import BUCKET, MINIO_ENDPOINT, MINIO_PASSWORD, MINIO_USER

TABLE = "twitch.user_information"
COLUMNS = [
    "observed_at", "user_id", "is_available",
    "channel_display_name", "type_of_user", "broadcaster_type", "created_at",
]
# Twitch отдаёт пустую строку для обычных пользователей: в таблице пишем читаемые значения.
TYPE_OF_USER = {"": "normal_user"}
BROADCASTER_TYPE = {"": "normal_broadcaster"}
UNAVAILABLE = (False, None, None, None, None)


def parse_time(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def naive_utc(value):
    """Сравнивать нужно значения одного вида: приводим к datetime без часового пояса (UTC)."""
    if value is None:
        return None
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def aware_utc(value):
    return None if value is None else value.replace(tzinfo=timezone.utc)


def state_from_user(user: dict) -> tuple:
    user_type = user.get("type") or ""
    broadcaster_type = user.get("broadcaster_type") or ""
    return (
        True,
        user["display_name"],
        TYPE_OF_USER.get(user_type, user_type),
        BROADCASTER_TYPE.get(broadcaster_type, broadcaster_type),
        naive_utc(parse_time(user["created_at"])),
    )


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_USER,
        aws_secret_access_key=MINIO_PASSWORD,
        region_name="us-east-1",
    )


def read_observations(s3, prefix: str) -> tuple[dict, int]:
    """{user_id: (observed_at, state)} из всех частей дня. Время наблюдения = collected_at части.
    Если id встретился дважды, "найден" важнее "не найден"."""
    obs, parts = {}, 0
    keys = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        keys += [o["Key"] for o in page.get("Contents", [])]
    for key in sorted(keys):
        body = json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
        observed_at = naive_utc(parse_time(body["collected_at"]))
        parts += 1
        for batch in body["batches"]:
            found = {u["id"]: u for u in batch["response"].get("data", [])}
            for uid in batch["requested"]:
                state = state_from_user(found[uid]) if uid in found else UNAVAILABLE
                prev = obs.get(int(uid))
                if prev is None or (state[0] and not prev[1][0]):
                    obs[int(uid)] = (observed_at, state)
    return obs, parts


def fetch_last(ch) -> dict:
    """Последняя строка каждого канала КАК ХРАНИТСЯ (с пустыми значениями), явный список столбцов."""
    rows = ch.query(
        "SELECT user_id, observed_at, is_available, channel_display_name, type_of_user, broadcaster_type, created_at "
        f"FROM {TABLE} ORDER BY user_id, observed_at DESC LIMIT 1 BY user_id"
    ).result_rows
    return {r[0]: (naive_utc(r[1]), (bool(r[2]), r[3], r[4], r[5], naive_utc(r[6]))) for r in rows}


def make_plan(obs: dict, last: dict):
    to_insert, counts, checked = [], Counter(), set()
    compared_available = 0  # сколько каналов с прошлой строкой "доступен" мы сравнивали (для предохранителя)
    for uid, (observed_at, state) in obs.items():
        prev = last.get(uid)
        if prev is None:
            counts["new_available" if state[0] else "new_unavailable"] += 1
        else:
            prev_at, prev_state = prev
            if prev_at >= observed_at:
                counts["skipped_not_newer"] += 1  # в журнале уже есть данные не старше этого наблюдения
                continue
            if prev_state[0]:
                compared_available += 1
            if state == prev_state:
                counts["unchanged"] += 1
                checked.add(uid)
                continue
            if prev_state[0] and not state[0]:
                counts["became_unavailable"] += 1
            elif not prev_state[0] and state[0]:
                counts["became_available"] += 1
            else:
                counts["attributes_changed"] += 1
        checked.add(uid)
        to_insert.append((uid, observed_at, state))
    return to_insert, counts, compared_available, checked


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", help="дата YYYY-MM-DD (UTC), по умолчанию сегодня")
    ap.add_argument("--test", action="store_true", help="читать raw/user_information_test/ (только локально)")
    ap.add_argument("--dry-run", action="store_true", help="только посчитать план, ничего не вставлять")
    ap.add_argument("--max-lost-share", type=float, default=0.02,
                    help="предохранитель: максимальная доля 'доступен -> пропал' за один запуск (значение оценочное)")
    ap.add_argument("--guard-min", type=int, default=200,
                    help="предохранитель включается, если сравнивалось не меньше стольких каналов")
    args = ap.parse_args()

    dt = args.date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    root = "raw/user_information_test" if args.test else "raw/user_information"
    prefix = f"{root}/dt={dt}/"

    obs, parts = read_observations(s3_client(), prefix)
    available = sum(1 for _, s in obs.values() if s[0])
    print(f"raw {prefix}: частей {parts}, каналов {len(obs)}, из них найдено {available}, не найдено {len(obs) - available}")
    if not obs:
        print("ОШИБКА: в raw нет данных за этот день")
        return 1

    ch = clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=8123,
        username=os.getenv("CLICKHOUSE_USER"),
        password=os.getenv("CLICKHOUSE_PASSWORD"),
    )
    last = fetch_last(ch)
    print(f"В журнале уже {len(last)} каналов")

    to_insert, counts, compared_available, checked = make_plan(obs, last)
    for name in ("new_available", "new_unavailable", "became_unavailable", "became_available",
                 "attributes_changed", "unchanged", "skipped_not_newer"):
        print(f"  {name}: {counts[name]}")

    lost = counts["became_unavailable"]
    share = lost / compared_available if compared_available else 0.0
    print(f"Пропали среди ранее доступных: {lost} из {compared_available} ({share:.2%})")
    if compared_available >= args.guard_min and share > args.max_lost_share:
        print(f"СТОП: доля пропавших каналов выше порога {args.max_lost_share:.2%}. Похоже на сбой API, ничего не вставлено.")
        return 2

    print(f"К вставке {len(to_insert)} строк")
    if args.dry_run:
        print("dry-run: вставка не выполнялась")
        return 0

    if to_insert:
        rows = [
            [aware_utc(observed_at), uid, st[0], st[1], st[2], st[3], aware_utc(st[4])]
            for uid, observed_at, st in to_insert
        ]
        ch.insert(TABLE, rows, column_names=COLUMNS)

    after = fetch_last(ch)
    mismatches = sum(1 for uid in checked if after.get(uid, (None, None))[1] != obs[uid][1])
    print(f"Проверка после вставки: каналов, у которых последняя строка не совпадает с наблюдением: {mismatches} (ожидается 0)")
    if mismatches:
        return 1
    print("OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
