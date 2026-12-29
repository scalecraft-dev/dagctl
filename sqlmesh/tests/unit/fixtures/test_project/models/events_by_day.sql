MODEL (
  name test_db.events_by_day,
  kind INCREMENTAL_BY_TIME_RANGE (
    time_column event_date
  ),
  cron '@daily',
  grain (event_type, event_date)
);

SELECT
  event_type::TEXT AS event_type,
  event_date::DATE AS event_date,
  COUNT(*)::INT AS event_count
FROM test_db.raw_events
WHERE event_date BETWEEN @start_date AND @end_date
GROUP BY event_type, event_date
