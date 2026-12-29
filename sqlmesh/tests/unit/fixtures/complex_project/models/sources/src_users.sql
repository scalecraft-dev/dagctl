MODEL (
  name test_db.src_users,
  kind FULL,
  cron '@daily',
  grain user_id
);

SELECT
  user_id::INT AS user_id,
  username::TEXT AS username,
  email::TEXT AS email,
  created_at::DATE AS created_at
FROM (
  VALUES
    (100, 'alice', 'alice@test.com', '2023-06-01'::DATE),
    (101, 'bob', 'bob@test.com', '2023-07-15'::DATE),
    (102, 'carol', 'carol@test.com', '2023-08-20'::DATE),
    (103, 'dave', 'dave@test.com', '2023-09-10'::DATE),
    (104, 'eve', 'eve@test.com', '2023-10-05'::DATE)
) AS t(user_id, username, email, created_at)
