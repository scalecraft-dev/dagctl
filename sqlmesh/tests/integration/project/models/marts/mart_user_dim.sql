MODEL (
  name test_db.mart_user_dim,
  kind SCD_TYPE_2 (
    unique_key user_id,
    updated_at_name updated_at
  ),
  cron '@daily',
  grain user_id
);

SELECT
  user_id::INT AS user_id,
  username::TEXT AS username,
  email::TEXT AS email,
  created_at::DATE AS created_at,
  created_at::TIMESTAMP AS updated_at
FROM test_db.stg_users
