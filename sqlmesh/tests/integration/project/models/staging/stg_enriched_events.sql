MODEL (
  name test_db.stg_enriched_events,
  kind EMBEDDED
);

SELECT
  e.event_id,
  e.event_type,
  e.user_id,
  u.username,
  e.product_id,
  e.event_ts,
  e.event_date
FROM test_db.stg_events AS e
LEFT JOIN test_db.stg_users AS u
  ON e.user_id = u.user_id
