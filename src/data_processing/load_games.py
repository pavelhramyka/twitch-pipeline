import json
import os
from datetime import datetime, timezone

from pipeline_connections import BUCKET, clickhouse_client, s3_client

s3 = s3_client()

keys = []
for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="raw/games/"):
    keys += [o["Key"] for o in page.get("Contents", [])]
if not keys:
    raise SystemExit("No files in raw/games/")
key = max(keys)  # в имени дата и время в UTC, максимум = самый свежий файл
payload = json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
print("Reading", key)

games = {r["game_id"]: {"name": r["name"], "igdb_id": ""} for r in payload["requested"]}
for page in payload["helix"]:
    for g in page["data"]:
        if g["id"] in games:
            games[g["id"]] = {"name": g["name"], "igdb_id": g["igdb_id"]}
by_id = {str(x["id"]): x for x in payload["igdb"]}

now = datetime.now(timezone.utc)
rows = []
for gid, g in games.items():
    item = by_id.get(g["igdb_id"]) if g["igdb_id"] else None
    ts = item.get("first_release_date") if item else None
    rows.append([
        int(gid),
        g["name"],
        int(g["igdb_id"]) if g["igdb_id"] else 0,
        item["name"] if item else "",
        datetime.fromtimestamp(ts, tz=timezone.utc).date() if ts else None,
        [x["name"] for x in item.get("genres", [])] if item else [],
        [x["name"] for x in item.get("themes", [])] if item else [],
        "igdb_id" if item else "unknown",
        now,
    ])

ch = clickhouse_client()
ch.command("TRUNCATE TABLE twitch.dim_games")
ch.insert(
    "twitch.dim_games",
    rows,
    column_names=["game_id", "game_name", "igdb_id", "igdb_name", "first_release_date",
                  "genres", "themes", "genre_source", "updated_at"],
)
print(f"Loaded {len(rows)} games, with genres: {sum(1 for r in rows if r[7] == 'igdb_id')}")