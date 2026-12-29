MODEL (
  name e2e.summary,
  kind FULL,
  cron '@daily',
  start '2 days ago'
);

SELECT
  COUNT(*)::INT AS days,
  COALESCE(SUM(minutes), 0)::INT AS minutes
FROM e2e.events_daily
