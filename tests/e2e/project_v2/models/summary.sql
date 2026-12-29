/* Second version of the project: a new column. */
MODEL (
  name e2e.summary,
  kind FULL,
  cron '@daily',
  start '2 days ago'
);

SELECT
  COUNT(*)::INT AS days,
  COALESCE(SUM(minutes), 0)::INT AS minutes,
  'v2'::TEXT AS label
FROM e2e.events_daily
