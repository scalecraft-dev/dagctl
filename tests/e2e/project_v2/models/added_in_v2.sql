/* Second version of the project: a new model. */
MODEL (
  name e2e.added_in_v2,
  kind FULL,
  cron '@daily',
  start '1 day ago'
);

SELECT
  days * 10 AS days_times_ten
FROM e2e.summary
