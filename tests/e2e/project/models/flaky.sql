/* Fails with a division by zero while e2e_ctl.settings['fail'] is 1. */
MODEL (
  name e2e.flaky,
  kind FULL,
  cron '@daily',
  start '1 day ago'
);

SELECT
  (
    1 / (
      SELECT
        CASE WHEN s.num = 1 THEN 0 ELSE 1 END
      FROM e2e_ctl.settings AS s
      WHERE
        s.key = 'fail'
    )
  )::INT AS ok
