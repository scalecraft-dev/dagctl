MODEL (
  name test_db.mart_daily_events,
  kind INCREMENTAL_BY_TIME_RANGE (
    time_column event_date
  ),
  cron '@daily',
  grain (event_type, event_date)
);

SELECT
  event_type::TEXT AS event_type,
  CAST(event_hour AS DATE)::DATE AS event_date,
  SUM(event_count)::INT AS total_events,
  SUM(unique_users)::INT AS total_unique_users
FROM test_db.int_events_hourly
WHERE event_hour BETWEEN @start_ds AND @end_ds
GROUP BY event_type, CAST(event_hour AS DATE)
