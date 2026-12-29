/* Downstream of the failing model: must not run until it succeeds. */
MODEL (
  name e2e.after_flaky,
  kind FULL,
  cron '@daily',
  start '1 day ago'
);

SELECT
  ok
FROM e2e.flaky
