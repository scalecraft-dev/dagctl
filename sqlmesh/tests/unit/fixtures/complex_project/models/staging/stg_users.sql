MODEL (
  name test_db.stg_users,
  kind VIEW
);

SELECT
  user_id,
  username,
  email,
  created_at
FROM test_db.src_users
