MODEL (
  name test_db.int_events_hourly,
  kind INCREMENTAL_BY_TIME_RANGE (
    time_column event_hour
  ),
  cron '@hourly',
  grain (event_type, event_hour)
);

SELECT
  event_type::TEXT AS event_type,
  DATE_TRUNC('hour', event_ts)::TIMESTAMP AS event_hour,
  COUNT(*)::INT AS event_count,
  COUNT(DISTINCT user_id)::INT AS unique_users
FROM test_db.stg_enriched_events
WHERE event_ts BETWEEN @start_ds AND @end_ds
GROUP BY event_type, DATE_TRUNC('hour', event_ts)
