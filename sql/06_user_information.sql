CREATE TABLE IF NOT EXISTS twitch.user_information
(
    observed_at                  DateTime('UTC'),
    user_id                      UInt64,
    is_available                 Bool,
    channel_display_name         Nullable(String),
    type_of_user                 LowCardinality(Nullable(String)),
    broadcaster_type             LowCardinality(Nullable(String)),
    created_at                   Nullable(DateTime('UTC'))
)
ENGINE = MergeTree
ORDER BY (user_id, observed_at);

CREATE OR REPLACE VIEW twitch.user_information_current AS 
SELECT
    t.user_id AS user_id,
    max(t.observed_at) AS last_checked_at,
    argMax(t.is_available, t.observed_at) AS is_available,
    argMax(t.channel_display_name, t.observed_at) AS channel_display_name,
    argMax(t.type_of_user, t.observed_at) AS type_of_user,
    argMax(t.broadcaster_type, t.observed_at) AS broadcaster_type,
    argMax(t.created_at, t.observed_at) AS created_at
FROM twitch.user_information AS t
GROUP BY t.user_id

