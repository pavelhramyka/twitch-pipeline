# Twitch streaming analytics pipeline

End-to-end data engineering project: collect live-stream snapshots, game data and channel follower counts from the Twitch API and game genres from the IGDB API,
process them with Spark, store them in ClickHouse and explore them in Superset. It also keeps a directory of channel attributes (broadcaster type, account creation date, availability).
Everything runs in Docker on a single VPS and is orchestrated by Airflow.
The project was first built and run locally in Docker, then moved to the server.

## Architecture

```mermaid
flowchart LR
    TW[Twitch Helix API] -->|"streams, every 10 min"| RAW[(MinIO raw: JSON)]
    IG[Twitch games + IGDB API] -->|"games, daily"| RAW
    TW -->|"followers, daily"| RAW
    TW -->|"user information, daily"| RAW
    RAW -->|"Spark, hourly"| STG[(MinIO staging: Parquet)]
    STG -->|"streams loader"| CH[(ClickHouse)]
    RAW -->|"dim_games loader, daily"| CH
    RAW -->|"followers loader, no Spark"| CH
    RAW -->|"user information loader, no Spark"| CH
    RAW -->|"backup, daily"| GD[(Google Drive)]
    CH --> SS[Superset dashboards]
    AF{{Airflow}} -.schedules.- TW
    AF -.schedules.- RAW
    AF -.schedules.- STG
```

| Layer | What it holds |
|---|---|
| `raw` | Untouched API responses: one JSON per top-2000 snapshot (`raw/streams/dt=.../hour=.../`) and one per games run (`raw/games/dt=.../`, Twitch games together with the matching IGDB items). Follower counts are the exception: only the extracted records (`user_id`, `total`) are stored, in parts of 2,000 channels (`raw/followers/dt=.../part_NNNNN.json`). User information is stored as returned by Get Users, together with the requested IDs (`raw/user_information/dt=.../part_NNNNN.json`) |
| `staging` | Flattened, typed Parquet, partitioned by day (`rank`, dedup, "no category" label) |
| ClickHouse | `stream_snapshots` (fact table), `dim_games` (genres from IGDB), `streamer_followers` (one row per streamer and day), `data_quality_log` (results of the quality checks), views `latest_snapshot`, `last_day` and `dq_latest`. `user_information` (change log of channel attributes) and the view `user_information_current` |

## Live demo

You can view the dashboards and charts by following the link https://77.216.170.107/dashboard/list/ .

Read-only demo account: username `viewer`, password `12345678`. The role only allows viewing the dashboards (no SQL Lab, no editing). The password is public on purpose. The server is a small VPS, so availability is not guaranteed, and the address changes if the server is rebuilt. The HTTPS certificate is issued for the IP address by Let's Encrypt and renewed automatically by Caddy.

## Dashboards

Screenshots taken on 2026-11-27. Metrics are computed among the top-2000 streams.

### Twitch overview: current snapshot
![Twitch overview](docs/images/twitch-overview.jpg)

### Audience structure: languages, concentration, genres, typical day
![Audience structure](docs/images/audience-structure.jpg)

Language shares, top-3 streamer concentration per game, genres (IGDB) and a typical-day profile by
language: average audience by hour of day (UTC) over the last 48 h, in % of the language's own peak.

### Last 24 hours: trends, viewer-hours, growth
![Last 24 hours](docs/images/last-24-hours.jpg)

Sliding 24-hour window ending at the last loaded snapshot (not calendar days): total audience,
top-5 games over time, viewer-hours by game, and game growth against the whole platform
(last 24 h vs the previous 24 h, games with 50,000+ viewer-hours only).

### Analytics for the Just Chatting category
Viewer-hours of the last 24 hours (sliding window) for streamers of the Just Chatting category and
the same viewer-hours by stream language. Only streams that were in the top 2000 are counted.

### Streamer statistics
One row per streamer over all complete days (up to the start of yesterday, UTC): first date seen in the
data, number of streams, average stream duration and average audience (average of per-stream averages).
Server-side pagination and search by login are enabled. SQL: `streamer_report` in
[`sql/superset_datasets.sql`](sql/superset_datasets.sql).

### Streamer followers
Followers of one channel by day. Pick a channel in the `Channel login` filter (the streamer's latest login; a streamer who changed login is found under the new one). SQL: `streamer_followers_daily` in [`sql/superset_datasets.sql`](sql/superset_datasets.sql). A value is taken during the daily collection (about 00:30-01:45 UTC), not at midnight. The count can go down, and the Y axis is truncated, so small changes look large. History starts on 2026-12-18.

### Broadcaster types
`Users by broadcaster type`: all known channels by their latest type. `Channels vs viewer-hours by broadcaster type`: share of channels and of viewer-hours per type among streamers of the last 24 hours.

### Dashboard definitions
Dashboards, charts and datasets are exported to `superset/exports/` (one folder per dashboard),
so they live in Git, not only inside the Superset container volume.
SQL of the virtual datasets is also in `sql/superset_datasets.sql`.
`pipeline_health` shows the results of the hourly data quality checks (`twitch.data_quality_log`).

To restore the dashboards:

1. Make sure ClickHouse has the tables and views (`sql/01_stream_snapshots.sql`, `sql/02_dim_games.sql`, `sql/03_data_quality_log.sql`, `sql/04_streamer_followers.sql`, `sql/05_views.sql`, `sql/06_user_information.sql`)
   and data (run the Airflow DAGs).
2. Build the zip files: `.\scripts\pack_superset_exports.ps1` (creates `superset/dist/*.zip`).
3. In Superset: Dashboards, Import, upload the zips one by one (`twitch_overview` first)
   and enter the ClickHouse password when asked (it is masked in the export).

Import was verified on a clean Superset instance (2026-11-28). To get one:
`docker compose --profile bi-test up -d superset-test` (http://localhost:8089, admin / admin123,
throwaway container without a volume).

Before committing anything, run `.\scripts\check_secrets.ps1` from the project root.

## Stack

Docker Compose, MinIO (S3), Spark 3.5.3, Airflow 3.4.0 (LocalExecutor), ClickHouse 26.10.4.207, Superset, Python 3.12. Data comes from the Twitch API and the IGDB API (see Data sources).

## Data sources

| Source | What is taken | How often | Limits |
|---|---|---|---|
| Twitch Helix, streams | top-2000 live streams (20 pages of 100) | every 10 min | one rate-limit bucket (800 points) per Client ID, shared by all requests made with an app token |
| Twitch Helix, games | `igdb_id` of the games seen in the snapshots | daily | same bucket |
| Twitch Helix, channel followers | `total` of every known streamer | daily | same bucket, one request per channel |
| Twitch Helix, users | broadcaster type, creation date and availability of known streamers | daily | same bucket |
| IGDB | genres of the games that have an `igdb_id` (200 games per request) | daily | 4 requests per second; authentication goes through Twitch OAuth |

Game genres are provided by [IGDB.com](https://www.igdb.com/). IGDB data is used under the IGDB API terms and the Twitch Developer Services Agreement.

## Repository layout

| Path | What it holds |
|---|---|
| `dags/` | One file per Airflow DAG (`<dag_id>_dag.py`) |
| `src/` | `api_data/`: `ingest_*.py` write to `raw`; `data_processing/`: `load_*.py` load into ClickHouse; `quality_checks.py` runs the data quality checks; `pipeline_connections.py` holds the shared code; `backup_raw.py` copies finished days of `raw` to Google Drive |
| `spark_jobs/` | `write_streams_staging.py`: Spark job from `raw` to `staging` (streams only) |
| `sql/` | `01`-`06`: ClickHouse objects, run in numeric order. `superset_datasets.sql`: queries of the Superset virtual datasets (not a migration, so it has no number) |
| `superset/exports/` | Exported Superset dashboards, one folder per dashboard |
| `docker/` | Dockerfiles for Airflow and Superset, `superset_config.py`, `Caddyfile` |
| `scripts/` | `check_secrets.ps1` (run before every commit), `pack_superset_exports.ps1` (builds importable zips) |
| `tests/` | `test_token_retry.py`, unit tests of the token retry logic |
| `.github/workflows/` | `secret-scan.yml`, secret scan on GitHub |
| `docs/images/` | Dashboard screenshots used in this README |
| root | `docker-compose.yml`, `.env.example`, `requirements.txt`, `LICENSE` |

## Airflow DAGs

| DAG | Schedule | Does |
|---|---|---|
| `ingest_streams` | every 10 min | Top-2000 streams snapshot into `raw` |
| `processing_streams` | hourly at :15 | Spark `raw` to `staging` (last 2 days), then load into ClickHouse |
| `dim_games` | daily 06:00 UTC | Games and IGDB genres into `raw`, then rebuild `dim_games` |
| `data_quality` | hourly at :40 | Nine checks on ClickHouse (freshness, gaps, duplicates, snapshot size, `dim_games` age, coverage, followers freshness, share of streamers missing on the latest day, duplicate keys). Results go to `twitch.data_quality_log`; ERROR fails the task, WARN skips it |
| `followers_daily` | daily 00:30 UTC | Followers count of every known streamer into `raw` (about 70 min, rate-limited), then load into `streamer_followers` |
| `user_information_daily` | daily <02:30> UTC | Channel attributes into `raw`, then load changes into `user_information` |
| `backup_raw` | daily 00:53 UTC | One `tar.gz` per finished UTC day and `raw` folder, uploaded to Google Drive with rclone; days already there are skipped |

## Design decisions

- **Raw is never modified.** Any downstream logic can be recomputed from it.
- **Idempotent steps.** Spark overwrites whole day partitions; the ClickHouse loader inserts only snapshots that are not there yet. Re-runs create no duplicates.
- **All timestamps are UTC.**
- **`rank` is stored explicitly.** Twitch order is not strictly sorted by viewers, so it cannot be restored from the table.
- **Hourly job reprocesses 2 days** so snapshots near midnight and missed runs are picked up automatically.
- **Followers skip Spark.** The records are already flat (`user_id`, `total`), so the loader reads `raw/followers/` directly. `raw` stays the source of truth.
- **Followers are collected and loaded idempotently.** The collector is resumable: a re-run asks Twitch only for the channels that are not saved in `raw` yet, and a failed request is skipped, never stored as 0. The loader inserts only the (`tracking_date`, `user_id`) pairs that are missing in ClickHouse, so a repeated or interrupted load is completed by the next run and creates no duplicates.
- **Followers are stored as returned**, including 0. Which zeros are real and which are blocked channels is not analysed.
- **`tracking_date` is the UTC date of the run**, passed from Airflow (`{{ ds }}`).

## Limitations

- Metrics describe the **top 2000 streams**, not the whole platform.
- Genres come from IGDB only where Twitch provides `igdb_id`: about 70% of viewers. The rest is `Unknown`
  (for example Just Chatting). A game with several genres is counted under its most common one in the catalog.
- Data has been collected on a VPS since 2026-12-04. Earlier data (from 2026-11-22) was collected on a laptop and has gaps.
- Local learning setup: default passwords in `docker-compose.yml` (Airflow, Postgres) must not be used anywhere else.
- MinIO stopped publishing images for its community edition (October 2025), so a pinned community mirror (`dappros/minio`, release `2025-09-07`) is used. The pinned image receives no security updates. MinIO is not exposed to the internet: only ports 22, 80 and 443 are open, and MinIO is reached through an SSH tunnel.
- A snapshot holds ~2000 streams, not always exactly 2000: Twitch sometimes returns a page of 99,
  and a stream that moves between pages while the 20 pages are read can appear twice (removed in Spark) or may be missed.
- Game growth is sensitive to the position of the window and to the day of the week, so treat percentages as indicative.
- The typical-day profile uses only 48 hours: weekdays and weekends are not separated yet.
- A stream is visible only while it is in the top 2000, so the first minutes of a stream may not be visible.
- Per-streamer statistics describe only the time a stream was inside the top 2000, and the duration is
  counted from `started_at` to the last snapshot plus ~5 minutes. A streamer with 1-2 streams has an
  average that is not representative.
- Some channels have a very large number of streams of about two hours each (probably automatic
  restarts of 24/7 broadcasts), so "number of streams" counts `stream_id` values, not separate shows.
- "First seen" is the first snapshot in this dataset, which starts on 2026-11-22. Earlier appearances are unknown.
- Followers history starts on 2026-12-18. Twitch returns only the current value, so it cannot be backfilled.
- Followers are not read at one moment: a pass takes about 70 minutes.
- Follower counts can go down as well as up; values are shown as returned by Twitch.
- Reading `total` works with an app token. The follower list itself requires a user token with the `moderator:read:followers` scope; without it Twitch returns only `total`, and that is all this project uses. This is observed behaviour, not a guarantee: if Twitch closes it, the collection fails with 401.
- The streamer list comes from ClickHouse, which lags up to one hour behind `raw`: a streamer who appeared in the last hour is added the next day.

## Run it

1. Copy `.env.example` to `.env` and fill in your Twitch app credentials
   (create an app at https://dev.twitch.tv/console, Client Type: Confidential). One Twitch app is enough: the same Client ID and Secret are used for the Twitch API and for IGDB, which authenticates through Twitch. On a server also set SITE_ADDRESS and SUPERSET_COOKIE_SECURE (see Deployment).
2. Start storage: `docker compose up -d`, then create the bucket `twitch-data` in the MinIO console (http://localhost:9001).
3. Create ClickHouse objects: run `sql/01_stream_snapshots.sql`, `sql/02_dim_games.sql`, `sql/03_data_quality_log.sql`, `sql/04_streamer_followers.sql`, `sql/05_views.sql`, `sql/06_user_information.sql`
   in numeric order. The numbers follow the dependencies: for example `05_views.sql` reads the table created by `03_data_quality_log.sql`.
   `sql/superset_datasets.sql` is not a migration (it only holds the queries of the Superset virtual datasets), so it is not run here and has no number
   (for example `Get-Content sql\01_stream_snapshots.sql | docker exec -i clickhouse clickhouse-client --user default --password <password> --multiquery`).
4. Airflow: `docker build -f docker/Dockerfile.airflow -t twitch-airflow:local .`, then
   `docker compose --profile airflow up airflow-init` and `docker compose --profile airflow up -d`.
   UI: http://localhost:8080. Enable the DAGs. A newly enabled DAG starts a run immediately, so `followers_daily` begins a full pass right away
   (one request per known streamer, about 70 minutes on the server's data). All requests made with the same Twitch Client ID share one rate-limit bucket,
   so a local copy that uses the server's credentials competes with the server's snapshots: keep the local DAGs paused unless you are testing,
   and do not run them with the server's credentials at the same time.
5. Superset (optional): `docker compose --profile bi build superset`, initialize it
   (`db upgrade`, `fab create-admin`, `init`), start with `docker compose --profile bi up -d superset`, UI: http://localhost:8088.
   Connect ClickHouse (host `clickhouse`, port 8123, database `twitch`).

## Tests

`python tests/test_token_retry.py` runs the unit tests of the token retry logic from the project root, in the virtual environment with the project dependencies.
The network and `sleep` are mocked, so the tests never call Twitch, and `pytest` is not required.

## Deployment on a server

- Only ports 22, 80 and 443 are open in the VPS firewall. ClickHouse, MinIO and Airflow are reachable only
  through an SSH tunnel (for example, local port 18080 to server port 8080 for Airflow).
- Caddy is the reverse proxy and gets a Let's Encrypt certificate for the server address:
  set `SITE_ADDRESS` and `SUPERSET_COOKIE_SECURE=true` in `.env`, then run
  `docker compose --profile public up -d caddy`. Superset itself listens only on `127.0.0.1:8088`.
- Superset reads ClickHouse with a separate read-only user (`GRANT SELECT ON twitch.*`).
- The public `viewer` user has a custom role with permissions to view dashboards only.
- Existing history can be copied between MinIO instances: `raw` is the source of truth, `staging` and
  ClickHouse are rebuilt from it with `write_streams_staging.py` and `load_streams.py`.
- Long-running services have `restart: unless-stopped`, so Docker brings them back after a server reboot or a crash.
- New SQL migrations are applied manually (for example `sql/04_streamer_followers.sql`).
- A newly enabled DAG starts a run immediately, so `followers_daily` begins a full pass right after it is switched on.

## Backup and restore

`raw` is the source of truth, so it is copied to Google Drive (`twitch-backup/<folder>/<folder>_dt=YYYY-MM-DD.tar.gz`). The current day is never packed. ClickHouse, `staging`, Superset state and `.env` are not part of this backup.

Setup:

1. Create your own Google OAuth client (Desktop app, scope `drive.file`) and publish the app, otherwise the token expires after 7 days.
2. Run `rclone config` and create a Drive remote named `gdrive`.
3. Copy `rclone.conf` to `./rclone/` (ignored by Git, contains secrets). On Linux: `chown -R 50000:0 rclone`.
4. Rebuild the Airflow image and enable `backup_raw`.

Restore:

1. Download the archives and unpack each with `tar -xzf <file> -C restore`.
2. Upload `restore/raw` to the `raw/` prefix of the MinIO bucket.
3. Rebuild `staging` and ClickHouse with the Spark job and the loaders.


## License

MIT, see [LICENSE](LICENSE).