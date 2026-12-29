/* Sleeps for e2e_ctl.settings['slow_seconds'], to hold a worker Job open
   while the test restarts the scheduler, and records each time it really
   runs so the test can tell if the work was done more than once. */
MODEL (
  name e2e.slow,
  kind FULL,
  cron '@daily',
  start '1 day ago'
);

SELECT
  PG_SLEEP((
    SELECT
      s.num
    FROM e2e_ctl.settings AS s
    WHERE
      s.key = 'slow_seconds'
  ))::TEXT AS slept,
  1::INT AS n;

@IF(
  @runtime_stage = 'evaluating',
  INSERT INTO e2e_ctl.runs (model) VALUES ('slow')
)
