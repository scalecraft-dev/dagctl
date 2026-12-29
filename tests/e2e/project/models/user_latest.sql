MODEL (
  name e2e.user_latest,
  kind INCREMENTAL_BY_UNIQUE_KEY (
    unique_key user_id
  ),
  cron '@daily',
  start '2 days ago'
);

SELECT
  user_id::INT AS user_id,
  name::TEXT AS name,
  @end_ds::DATE AS seen_on
FROM e2e.users
