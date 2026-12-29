MODEL (
  name test_db.stg_events,
  kind VIEW
);

SELECT
  event_id,
  event_type,
  user_id,
  product_id,
  event_ts,
  event_date
FROM test_db.src_events
