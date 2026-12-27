"""Ежедневный сбор числа фолловеров -> raw/followers/dt=.../part_NNNNN.json (MinIO)."""
import argparse
import json
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import requests

from pipeline_connections import BUCKET, CLIENT_ID, clickhouse_client, get_token, s3_client

URL = "https://api.twitch.tv/helix/channels/followers"
CHUNK_SIZE = 2000


class RateGate:
    """Общий ограничитель: ждём, пока Ratelimit-Remaining ниже резерва, и при 429."""

    def __init__(self, reserve: int):
        self.reserve = reserve
        self.pause_until = 0.0
        self.pauses = 0
        self.lock = threading.Lock()

    def wait(self):
        delay = self.pause_until - time.time()
        if delay > 0:
            time.sleep(delay)

    def update(self, resp, force: bool = False):
        remaining = resp.headers.get("Ratelimit-Remaining")
        reset = resp.headers.get("Ratelimit-Reset")
        low = remaining is not None and int(remaining) < self.reserve
        if not (low or force):
            return
        # ДОПУЩЕНИЕ 3: Reset = Unix-время в секундах; зажимаем 1..30 с
        wait = 1.0
        if reset is not None:
            wait = min(max(int(reset) - time.time(), 1.0), 30.0)
        with self.lock:
            until = time.time() + wait
            if until > self.pause_until:
                self.pause_until = until
                self.pauses += 1


class TokenHolder:
    def __init__(self):
        self.lock = threading.Lock()
        self.token = get_token()

    def refresh(self, old: str):
        with self.lock:
            if self.token == old:  # обновляем один раз, даже если 401 увидели несколько потоков
                self.token = get_token()
            return self.token


def fetch_total(user_id: str, tokens: TokenHolder, gate: RateGate) -> int | None:
    """total фолловеров или None, если после повторов не получилось. 401 дважды -> исключение."""
    refreshed = False
    for attempt in range(4):
        gate.wait()
        token = tokens.token
        try:
            resp = requests.get(
                URL,
                headers={"Client-Id": CLIENT_ID, "Authorization": f"Bearer {token}"},
                params={"broadcaster_id": user_id, "first": 1},
                timeout=10,
            )
        except requests.RequestException:
            time.sleep(2 ** attempt)
            continue
        if resp.status_code == 401:
            if refreshed:
                raise RuntimeError("Twitch: 401 после обновления токена")
            tokens.refresh(token)
            refreshed = True
            continue
        if resp.status_code == 429:
            gate.update(resp, force=True)
            continue
        if resp.status_code >= 500:
            time.sleep(2 ** attempt)
            continue
        if resp.status_code != 200:
            return None  # например 400: пропуск, не ноль
        gate.update(resp)
        return resp.json().get("total")
    return None


def get_user_ids(limit: int | None) -> list[str]:

    client = clickhouse_client()
    sql = "SELECT DISTINCT toString(user_id) AS u FROM twitch.stream_snapshots ORDER BY cityHash64(u)"
    if limit:
        sql += f" LIMIT {int(limit)}"
    return [r[0] for r in client.query(sql).result_rows]


def load_done(s3, prefix: str) -> tuple[set[str], int]:
    """Уже собранные user_id и число существующих частей."""
    done, parts = set(), 0
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            parts += 1
            body = s3.get_object(Bucket=BUCKET, Key=obj["Key"])["Body"].read()
            done.update(r["user_id"] for r in json.loads(body)["results"])
    return done, parts


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, help="тест: N случайных каналов, пишем в raw/followers_test/")
    ap.add_argument("--date", help="логическая дата YYYY-MM-DD (UTC), по умолчанию сегодня")
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--reserve", type=int, default=200)
    args = ap.parse_args()

    dt = args.date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    root = "raw/followers_test" if args.limit else "raw/followers"
    prefix = f"{root}/dt={dt}/"

    s3 = s3_client()
    done, parts = load_done(s3, prefix)
    todo = [u for u in get_user_ids(args.limit) if u not in done]
    print(f"dt={dt}: уже собрано {len(done)}, осталось {len(todo)}, префикс {prefix}")

    tokens, gate = TokenHolder(), RateGate(args.reserve)
    ok = failed_total = 0
    t0 = time.time()

    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        for i in range(0, len(todo), CHUNK_SIZE):
            chunk = todo[i : i + CHUNK_SIZE]
            totals = list(pool.map(lambda u: fetch_total(u, tokens, gate), chunk))
            results = [{"user_id": u, "total": t} for u, t in zip(chunk, totals) if t is not None]
            failed = [u for u, t in zip(chunk, totals) if t is None]
            parts += 1
            payload = {
                "dt": dt,
                "collected_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "results": results,
                "failed": failed,
            }
            key = f"{prefix}part_{parts:05d}.json"
            s3.put_object(
                Bucket=BUCKET, Key=key, ContentType="application/json",
                Body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            )
            ok += len(results)
            failed_total += len(failed)
            print(f"  {key}: ok {len(results)}, failed {len(failed)}, {time.time() - t0:.0f} с")

    print(f"Готово: ok {ok}, failed {failed_total}, пауз ограничителя {gate.pauses}, {time.time() - t0:.0f} с")
    
    if failed_total:
        sys.exit(1)


if __name__ == "__main__":
    main()