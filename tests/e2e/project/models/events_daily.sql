/* Daily rollup of the hourly table. A day is only right (1440 minutes) if all
   24 of its hourly intervals were filled before this ran. */
MODEL (
  name e2e.events_daily,
  kind INCREMENTAL_BY_TIME_RANGE (
    time_column day_ts
  ),
  cron '@daily',
  start '2 days ago',
  grain day_ts
);

SELECT
  DATE_TRUNC('day', minute_ts)::TIMESTAMP AS day_ts,
  SUM(events)::INT AS minutes
FROM e2e.events_hourly_v
WHERE
  minute_ts BETWEEN @start_ts AND @end_ts
GROUP BY
  1
