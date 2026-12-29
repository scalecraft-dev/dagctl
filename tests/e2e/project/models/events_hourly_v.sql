/* A view between the hourly and daily tables: the scheduler must look through it. */
MODEL (
  name e2e.events_hourly_v,
  kind VIEW
);

SELECT
  minute_ts,
  events
FROM e2e.events_hourly
