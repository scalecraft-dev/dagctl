MODEL (
  name test_db.raw_events,
  kind FULL,
  cron '@daily',
  grain event_id
);

SELECT
  event_id::INT AS event_id,
  event_type::TEXT AS event_type,
  event_date::DATE AS event_date,
  user_id::INT AS user_id
FROM (
  VALUES
    (1, 'click', '2024-01-01', 100),
    (2, 'view', '2024-01-01', 101),
    (3, 'click', '2024-01-01', 102),
    (4, 'purchase', '2024-01-02', 100),
    (5, 'click', '2024-01-02', 103),
    (6, 'view', '2024-01-03', 101),
    (7, 'purchase', '2024-01-03', 104)
) AS t(event_id, event_type, event_date, user_id)
