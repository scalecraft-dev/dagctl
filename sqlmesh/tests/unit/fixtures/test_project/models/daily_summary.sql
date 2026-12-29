MODEL (
  name test_db.daily_summary,
  kind INCREMENTAL_BY_TIME_RANGE (
    time_column event_date
  ),
  cron '@daily',
  grain event_date
);

SELECT
  event_date::DATE AS event_date,
  SUM(event_count)::INT AS total_events
FROM test_db.events_by_day
WHERE event_date BETWEEN @start_date AND @end_date
GROUP BY event_date
