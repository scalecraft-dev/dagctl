MODEL (
  name test_db.mart_user_activity,
  kind INCREMENTAL_BY_TIME_RANGE (
    time_column activity_date
  ),
  cron '@daily',
  grain (user_id, activity_date)
);

SELECT
  s.user_id::INT AS user_id,
  CAST(s.session_hour AS DATE)::DATE AS activity_date,
  SUM(s.events_in_session)::INT AS total_events,
  COUNT(DISTINCT e.event_type)::INT AS distinct_event_types
FROM test_db.int_user_sessions AS s
LEFT JOIN test_db.int_events_hourly AS e
  ON s.session_hour = e.event_hour
WHERE s.session_hour BETWEEN @start_ds AND @end_ds
GROUP BY s.user_id, CAST(s.session_hour AS DATE)
