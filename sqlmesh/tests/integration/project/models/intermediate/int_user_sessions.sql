MODEL (
  name test_db.int_user_sessions,
  kind INCREMENTAL_BY_TIME_RANGE (
    time_column session_hour
  ),
  cron '@hourly',
  grain (user_id, session_hour)
);

SELECT
  user_id::INT AS user_id,
  DATE_TRUNC('hour', event_ts)::TIMESTAMP AS session_hour,
  COUNT(*)::INT AS events_in_session,
  MIN(event_ts)::TIMESTAMP AS session_start,
  MAX(event_ts)::TIMESTAMP AS session_end
FROM test_db.stg_events
WHERE event_ts BETWEEN @start_ds AND @end_ds
GROUP BY user_id, DATE_TRUNC('hour', event_ts)
