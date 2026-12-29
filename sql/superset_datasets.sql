-- Virtual datasets of Superset (SQL Lab -> Save dataset). Kept here so dashboards can be rebuilt.

-- Dataset: language_share
SELECT
    language,
    sum(viewer_count) AS viewers,
    round(100 * sum(viewer_count) / (SELECT sum(viewer_count) FROM twitch.latest_snapshot), 1) AS share_pct
FROM twitch.latest_snapshot
GROUP BY language
ORDER BY viewers DESC
LIMIT 10;

-- Dataset: game_concentration
SELECT
    game_name,
    sum(viewer_count) AS viewers,
    count() AS streams,
    round(100 * arraySum(arraySlice(arrayReverseSort(groupArray(viewer_count)), 1, 3))
          / sum(viewer_count), 1) AS top3_share_pct
FROM twitch.latest_snapshot
WHERE game_id != 0
GROUP BY game_name
HAVING streams >= 5
ORDER BY viewers DESC
LIMIT 10;

-- Dataset: genre_audience
-- A game with several genres is counted under its most common genre in the IGDB catalog.
WITH
    genre_freq AS (
        SELECT genre, count() AS games
        FROM twitch.dim_games
        ARRAY JOIN genres AS genre
        GROUP BY genre
    ),
    main_genre AS (
        SELECT g.game_id AS game_id, argMax(g.genre, f.games) AS genre
        FROM (SELECT game_id, genre FROM twitch.dim_games ARRAY JOIN genres AS genre) AS g
        INNER JOIN genre_freq AS f ON g.genre = f.genre
        GROUP BY g.game_id
    )
SELECT
    if(m.genre = '', 'Unknown', m.genre) AS genre_name,
    sum(s.viewer_count) AS viewers,
    round(100 * sum(s.viewer_count) / (SELECT sum(viewer_count) FROM twitch.latest_snapshot), 1) AS share_pct
FROM twitch.latest_snapshot AS s
LEFT JOIN main_genre AS m ON s.game_id = m.game_id
GROUP BY genre_name
ORDER BY viewers DESC;

-- Datasets on views (no SQL): latest_snapshot, last_day (see 05_views.sql)
-- Custom metric on the "Last 24 hours" dashboard, name viewers_per_snapshot:
--   SUM(viewer_count) / COUNT(DISTINCT snapshot_ts)


-- Dataset: game_growth (viewer-hours of the last 24h vs the previous 24h, compared to the whole platform)
WITH
    (SELECT max(snapshot_ts) FROM twitch.stream_snapshots) AS mx_ts,
    snaps AS (
        SELECT
            snapshot_ts,
            dateDiff('second',
                lagInFrame(snapshot_ts, 1, snapshot_ts) OVER (
                    ORDER BY snapshot_ts
                    ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
                ),
                snapshot_ts) AS gap_sec
        FROM (
            SELECT DISTINCT snapshot_ts FROM twitch.stream_snapshots
            WHERE snapshot_ts > mx_ts - INTERVAL 2 DAY
        )
    ),
    per_game AS (
        SELECT
            s.game_id AS game_id,
            argMax(s.game_name, s.snapshot_ts) AS game,
            round(sumIf(s.viewer_count * g.gap_sec / 3600, s.snapshot_ts <= mx_ts - INTERVAL 1 DAY)) AS vh_prev,
            round(sumIf(s.viewer_count * g.gap_sec / 3600, s.snapshot_ts > mx_ts - INTERVAL 1 DAY)) AS vh_now
        FROM twitch.stream_snapshots AS s
        INNER JOIN snaps AS g ON s.snapshot_ts = g.snapshot_ts
        WHERE s.snapshot_ts > mx_ts - INTERVAL 2 DAY
          AND g.gap_sec BETWEEN 1 AND 1800
          AND s.game_id != 0
        GROUP BY s.game_id
    )
SELECT
    game,
    vh_prev,
    vh_now,
    round(100 * (vh_now - vh_prev) / vh_prev, 1) AS growth_pct,
    round(100 * ((vh_now / vh_prev) / (p_now / p_prev) - 1), 1) AS vs_platform_pct
FROM (
    SELECT
        game,
        vh_prev,
        vh_now,
        sum(vh_prev) OVER () AS p_prev,
        sum(vh_now) OVER () AS p_now
    FROM per_game
)
WHERE vh_prev >= 50000 AND vh_now > 0
ORDER BY vs_platform_pct DESC;

-- Dataset: language_hourly (typical day: average audience by hour of day for the top-5 languages, last 48 h)
WITH
    (SELECT max(snapshot_ts) FROM twitch.stream_snapshots) AS mx_ts,
    top_lang AS (
        SELECT language
        FROM twitch.stream_snapshots
        WHERE snapshot_ts > mx_ts - INTERVAL 48 HOUR
        GROUP BY language
        ORDER BY sum(viewer_count) DESC
        LIMIT 5
    ),
    hourly AS (
        SELECT language, hour, round(avg(viewers)) AS avg_viewers
        FROM (
            SELECT snapshot_ts, toHour(snapshot_ts) AS hour, language, sum(viewer_count) AS viewers
            FROM twitch.stream_snapshots
            WHERE snapshot_ts > mx_ts - INTERVAL 48 HOUR
              AND language IN (SELECT language FROM top_lang)
            GROUP BY snapshot_ts, language
        )
        GROUP BY language, hour
    )
SELECT
    language,
    hour AS hour_utc,
    toDateTime('2026-01-01 00:00:00') + toIntervalHour(hour) AS hour_ts,
    concat(leftPad(toString(hour), 2, '0'), ':00') AS hour_label,
    avg_viewers,
    round(100 * avg_viewers / max(avg_viewers) OVER (PARTITION BY language), 1) AS pct_of_peak
FROM hourly
ORDER BY language, hour_utc

-- Dataset: game_viewer_hours (viewer-hours of the last 24 h by game; only intervals from 1 s to 30 min count)
WITH snaps AS (
    SELECT
        snapshot_ts,
        dateDiff('second',
            lagInFrame(snapshot_ts, 1, snapshot_ts) OVER (
                ORDER BY snapshot_ts
                ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
            ),
            snapshot_ts) AS gap_sec
    FROM (SELECT DISTINCT snapshot_ts FROM twitch.last_day)
)
SELECT
    s.game_id AS game_id,
    argMax(s.game_name, s.snapshot_ts) AS game,
    round(sum(s.viewer_count * g.gap_sec / 3600)) AS viewer_hours
FROM twitch.last_day AS s
INNER JOIN snaps AS g ON s.snapshot_ts = g.snapshot_ts
WHERE g.gap_sec BETWEEN 1 AND 1800
  AND s.game_id != 0
GROUP BY s.game_id
ORDER BY viewer_hours DESC;

-- Dataset: streamer_viewer_hours (same logic per streamer, Just Chatting only, game_id 509658)
WITH snaps AS (
    SELECT
        snapshot_ts,
        dateDiff('second',
            lagInFrame(snapshot_ts, 1, snapshot_ts) OVER (
                ORDER BY snapshot_ts
                ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
            ),
            snapshot_ts) AS gap_sec
    FROM (SELECT DISTINCT snapshot_ts FROM twitch.last_day)
)
SELECT
    argMax(s.user_login, s.snapshot_ts) AS user_login,
    argMax(s.language, s.snapshot_ts) AS language,
    round(sum(s.viewer_count * g.gap_sec / 3600)) AS viewer_hours
FROM twitch.last_day AS s
INNER JOIN snaps AS g ON s.snapshot_ts = g.snapshot_ts
WHERE g.gap_sec BETWEEN 1 AND 1800
  AND s.game_id = 509658
GROUP BY s.user_id
ORDER BY viewer_hours DESC;

-- Dataset: streamer_report (one row per streamer, all complete days up to the start of yesterday, UTC)
-- avg_viewers is the average of per-stream averages; duration is from started_at to the last snapshot ~ 5 min.
WITH streams AS (
    SELECT
        user_id,
        argMax(user_login, snapshot_ts) AS user_login,
        stream_id,
        started_at,
        min(snapshot_ts) AS first_snapshot,
        max(snapshot_ts) AS last_snapshot,
        count(snapshot_ts) AS snapshots,
        avg(viewer_count) AS avg_viewers,
        dateDiff('minute', started_at, max(snapshot_ts)) + 5 AS duration_min
    FROM twitch.stream_snapshots
    WHERE snapshot_ts < toStartOfDay(now('UTC')) - INTERVAL 1 DAY
    GROUP BY stream_id, user_id, started_at
)
SELECT
    user_id,
    argMax(user_login, last_snapshot) AS user_login,
    toDate(min(first_snapshot)) AS first_seen,
    count(stream_id) AS streams,
    round(avg(duration_min)) AS avg_duration_min,
    round(avg(avg_viewers)) AS avg_viewers
FROM streams
GROUP BY user_id;

-- One row per streamer (by user_id), games counted by game_id; rows with name '(no category)' are skipped)
with games_to_user as (
	select 
		max(snapshot_ts) as last_snapshot, 
		user_id, 
		argMax(user_login, snapshot_ts) as last_user_login,
		argMax(game_name, snapshot_ts) as games
	from twitch.stream_snapshots
	where game_name != '(no category)'
	group by user_id, game_id 
	)
select
	argMax(last_user_login, last_snapshot) as user_login,
	count(games) as games_count, 
	arrayStringConcat(arraySort(groupUniqArray(games)), ', ')  as streamer_games
from games_to_user
group by user_id
order by games_count DESC

-- Dataset: streamer_followers_daily
WITH logins AS (
    SELECT
        user_id,
        argMax(user_login, snapshot_ts) AS user_login
    FROM twitch.stream_snapshots
    GROUP BY user_id
)
SELECT
    f.tracking_date AS tracking_date,
    f.user_id       AS user_id,
    l.user_login    AS user_login,
    f.followers     AS followers
FROM twitch.streamer_followers AS f
INNER JOIN logins AS l ON f.user_id = l.user_id

-- Datasets: user_information_broadcaster_type and user_information_audience_share

SELECT user_id, if(is_available, broadcaster_type, 'unavailable') AS broadcaster_group
FROM twitch.user_information_current

WITH (SELECT max(snapshot_ts) FROM twitch.stream_snapshots) - INTERVAL 24 HOUR AS since
SELECT
    coalesce(nullIf(i.broadcaster_group, ''), 'unknown') AS broadcaster_group,
    round(100 * count() / sum(count()) OVER (), 2) AS channels_share_pct,
    round(100 * sum(s.viewer_hours) / sum(sum(s.viewer_hours)) OVER (), 2) AS viewer_hours_share_pct
FROM
(
    -- одна строка на канал
    SELECT ss.user_id AS user_id, sum(ss.viewer_count * t.seconds / 3600) AS viewer_hours
    FROM twitch.stream_snapshots AS ss
    INNER JOIN
    (
        -- длина интервала для каждого снимка
        SELECT
            snapshot_ts,
            lagInFrame(snapshot_ts) OVER (ORDER BY snapshot_ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS prev_ts,
            least(greatest(dateDiff('second', prev_ts, snapshot_ts), 1), 1800) AS seconds
        FROM
        (
            SELECT DISTINCT snapshot_ts
            FROM twitch.stream_snapshots
            WHERE snapshot_ts >= since
        )
    ) AS t USING (snapshot_ts)
    WHERE ss.snapshot_ts >= since AND toUnixTimestamp(t.prev_ts) > 0
    GROUP BY ss.user_id
) AS s
LEFT JOIN
(
    SELECT
        user_id,
        if(is_available, broadcaster_type, 'unavailable') AS broadcaster_group
    FROM twitch.user_information_current
) AS i ON s.user_id = i.user_id
GROUP BY broadcaster_group
ORDER BY viewer_hours_share_pct DESC