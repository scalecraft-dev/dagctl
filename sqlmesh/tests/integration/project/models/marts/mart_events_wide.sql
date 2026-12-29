MODEL (
  name test_db.mart_events_wide,
  kind INCREMENTAL_BY_TIME_RANGE (
    time_column event_date
  ),
  cron '@daily',
  grain event_date
);

SELECT
  event_date::DATE AS event_date,
  SUM(CASE WHEN event_type = 'click' THEN total_events ELSE 0 END)::INT AS clicks,
  SUM(CASE WHEN event_type = 'view' THEN total_events ELSE 0 END)::INT AS views,
  SUM(CASE WHEN event_type = 'purchase' THEN total_events ELSE 0 END)::INT AS purchases
FROM test_db.mart_daily_events
WHERE event_date BETWEEN @start_date AND @end_date
GROUP BY event_date
