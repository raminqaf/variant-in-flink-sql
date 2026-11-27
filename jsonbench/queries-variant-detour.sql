-- The five queries of JSONBench by ClickHouse, https://github.com/ClickHouse/JSONBench, adapted to Flink SQL.
-- gen_queries.py writes one queries-*.sql file per setup from queries.template.sql.
-- Licensed under CC BY-NC-SA 4.0, https://creativecommons.org/licenses/by-nc-sa/4.0/, unlike the rest of this repository.

-- Q1 Top event types
SELECT event, COUNT(*) AS cnt
FROM (SELECT JSON_VALUE(JSON_STRING(v['commit']['collection']), '$') AS event FROM bluesky)
GROUP BY event
ORDER BY cnt DESC;

-- Q2 Top event types with unique users per event type
SELECT event, COUNT(*) AS cnt, COUNT(DISTINCT user_id) AS users
FROM (SELECT JSON_VALUE(JSON_STRING(v['commit']['collection']), '$') AS event, JSON_VALUE(JSON_STRING(v['did']), '$') AS user_id FROM bluesky
      WHERE JSON_VALUE(JSON_STRING(v['kind']), '$') = 'commit' AND JSON_VALUE(JSON_STRING(v['commit']['operation']), '$') = 'create')
GROUP BY event
ORDER BY cnt DESC;

-- Q3 Events per hour of day, UTC
SELECT event, hour_of_day, COUNT(*) AS cnt
FROM (SELECT JSON_VALUE(JSON_STRING(v['commit']['collection']), '$') AS event, MOD(CAST(JSON_VALUE(JSON_STRING(v['time_us']), '$') AS BIGINT) / 3600000000, 24) AS hour_of_day FROM bluesky
      WHERE JSON_VALUE(JSON_STRING(v['kind']), '$') = 'commit' AND JSON_VALUE(JSON_STRING(v['commit']['operation']), '$') = 'create'
        AND JSON_VALUE(JSON_STRING(v['commit']['collection']), '$') IN ('app.bsky.feed.post', 'app.bsky.feed.repost', 'app.bsky.feed.like'))
GROUP BY event, hour_of_day
ORDER BY hour_of_day, event;

-- Q4 Top 3 post veterans
SELECT user_id, TO_TIMESTAMP_LTZ(MIN(time_us) / 1000, 3) AS first_post_ts
FROM (SELECT JSON_VALUE(JSON_STRING(v['did']), '$') AS user_id, CAST(JSON_VALUE(JSON_STRING(v['time_us']), '$') AS BIGINT) AS time_us FROM bluesky
      WHERE JSON_VALUE(JSON_STRING(v['kind']), '$') = 'commit' AND JSON_VALUE(JSON_STRING(v['commit']['operation']), '$') = 'create' AND JSON_VALUE(JSON_STRING(v['commit']['collection']), '$') = 'app.bsky.feed.post')
GROUP BY user_id
ORDER BY first_post_ts ASC
LIMIT 3;

-- Q5 Top 3 users with the longest activity
SELECT user_id, (MAX(time_us) - MIN(time_us)) / 1000 AS activity_span_ms
FROM (SELECT JSON_VALUE(JSON_STRING(v['did']), '$') AS user_id, CAST(JSON_VALUE(JSON_STRING(v['time_us']), '$') AS BIGINT) AS time_us FROM bluesky
      WHERE JSON_VALUE(JSON_STRING(v['kind']), '$') = 'commit' AND JSON_VALUE(JSON_STRING(v['commit']['operation']), '$') = 'create' AND JSON_VALUE(JSON_STRING(v['commit']['collection']), '$') = 'app.bsky.feed.post')
GROUP BY user_id
ORDER BY activity_span_ms DESC
LIMIT 3;
