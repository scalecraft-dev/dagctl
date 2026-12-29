MODEL (
  name test_db.mart_events_summary,
  kind INCREMENTAL_BY_TIME_RANGE (
    time_column event_date
  ),
  cron '@daily',
  grain event_date
);

SELECT
  event_date::DATE AS event_date,
  SUM(total_events)::INT AS total_events,
  SUM(total_unique_users)::INT AS total_unique_users
FROM test_db.mart_daily_events
WHERE event_date BETWEEN @start_date AND @end_date
GROUP BY event_date
