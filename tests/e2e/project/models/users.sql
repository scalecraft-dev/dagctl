MODEL (
  name e2e.users,
  kind SEED (
    path '../seeds/users.csv'
  ),
  columns (
    user_id INT,
    name TEXT
  )
);
