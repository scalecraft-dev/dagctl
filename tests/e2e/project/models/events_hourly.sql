/* One row per minute of the interval: exactly 60 rows per hourly interval. */
MODEL (
  name e2e.events_hourly,
  kind INCREMENTAL_BY_TIME_RANGE (
    time_column minute_ts
  ),
  cron '@hourly',
  start '3 days ago',
  grain minute_ts
);

SELECT
  t.minute_ts::TIMESTAMP AS minute_ts,
  1::INT AS events
FROM GENERATE_SERIES(@start_ts::TIMESTAMP, @end_ts::TIMESTAMP, INTERVAL '1 minute') AS t(minute_ts)
WHERE
  t.minute_ts BETWEEN @start_ts AND @end_ts
