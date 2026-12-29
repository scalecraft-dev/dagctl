MODEL (
  name test_db.rpt_executive_dashboard,
  kind VIEW
);

SELECT
  s.event_date,
  s.total_events,
  s.total_unique_users,
  a.total_active_users
FROM test_db.mart_events_summary AS s
LEFT JOIN (
  SELECT
    activity_date,
    COUNT(DISTINCT user_id)::INT AS total_active_users
  FROM test_db.mart_user_activity
  GROUP BY activity_date
) AS a
  ON s.event_date = a.activity_date
