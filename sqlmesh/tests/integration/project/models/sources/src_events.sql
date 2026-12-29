MODEL (
  name test_db.src_events,
  kind FULL,
  cron '@daily',
  grain event_id
);

SELECT
  event_id::INT AS event_id,
  event_type::TEXT AS event_type,
  user_id::INT AS user_id,
  product_id::INT AS product_id,
  event_ts::TIMESTAMP AS event_ts,
  event_date::DATE AS event_date
FROM (
  VALUES
    (1, 'click', 100, 10, '2024-01-01 08:00:00'::TIMESTAMP, '2024-01-01'::DATE),
    (2, 'view', 101, 11, '2024-01-01 09:30:00'::TIMESTAMP, '2024-01-01'::DATE),
    (3, 'purchase', 100, 10, '2024-01-01 14:00:00'::TIMESTAMP, '2024-01-01'::DATE),
    (4, 'click', 102, 12, '2024-01-02 10:00:00'::TIMESTAMP, '2024-01-02'::DATE),
    (5, 'view', 103, 10, '2024-01-02 11:00:00'::TIMESTAMP, '2024-01-02'::DATE),
    (6, 'purchase', 101, 11, '2024-01-02 15:00:00'::TIMESTAMP, '2024-01-02'::DATE),
    (7, 'click', 100, 13, '2024-01-03 09:00:00'::TIMESTAMP, '2024-01-03'::DATE),
    (8, 'view', 104, 10, '2024-01-03 12:00:00'::TIMESTAMP, '2024-01-03'::DATE)
) AS t(event_id, event_type, user_id, product_id, event_ts, event_date)
