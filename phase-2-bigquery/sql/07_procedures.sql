-- Lab 2.7 — Procedural SQL: the BigQuery counterpart of a PL/SQL package procedure.
-- A daily load procedure with parameters, a run log, row-count checks and
-- error handling. Run the numbered blocks one at a time: block 4's second CALL
-- fails on purpose, and a failure stops the rest of a multi-statement run.

-- 1) Run log table (one row per procedure run).
CREATE TABLE IF NOT EXISTS dev_curated.etl_run_log (
  run_id        STRING,
  proc_name     STRING,
  run_date      DATE,
  status        STRING,
  rows_written  INT64,
  message       STRING,
  started_at    TIMESTAMP,
  ended_at      TIMESTAMP
);

-- 2) Daily summary target.
CREATE TABLE IF NOT EXISTS dev_curated.daily_card_summary (
  run_date          DATE,
  card_id           STRING,
  txns              INT64,
  total_usd         FLOAT64,
  declined_txns     INT64
)
PARTITION BY run_date
CLUSTER BY card_id;

-- 3) The procedure. Idempotent: deletes the day's partition before reloading.
CREATE OR REPLACE PROCEDURE dev_curated.load_daily_card_summary(p_run_date DATE, p_min_rows INT64)
BEGIN
  DECLARE v_run_id STRING DEFAULT GENERATE_UUID();
  DECLARE v_started TIMESTAMP DEFAULT CURRENT_TIMESTAMP();
  DECLARE v_rows INT64 DEFAULT 0;

  BEGIN
    BEGIN TRANSACTION;

    DELETE FROM dev_curated.daily_card_summary WHERE run_date = p_run_date;

    INSERT INTO dev_curated.daily_card_summary
    SELECT
      p_run_date,
      card_id,
      COUNT(*),
      ROUND(SUM(amount_usd), 2),
      COUNTIF(status = 'DECLINED')
    FROM dev_curated.card_txn
    WHERE DATE(txn_ts) = p_run_date
    GROUP BY card_id;

    SET v_rows = @@row_count;

    -- Data-quality gate: fail the load if the day looks too small.
    IF v_rows < p_min_rows THEN
      RAISE USING MESSAGE = FORMAT('Row check failed for %t: %d rows < minimum %d',
                                   p_run_date, v_rows, p_min_rows);
    END IF;

    COMMIT TRANSACTION;

    INSERT INTO dev_curated.etl_run_log
    VALUES (v_run_id, 'load_daily_card_summary', p_run_date, 'SUCCESS', v_rows,
            NULL, v_started, CURRENT_TIMESTAMP());

  EXCEPTION WHEN ERROR THEN
    -- @@error.message holds the failure text, like SQLERRM in PL/SQL.
    ROLLBACK TRANSACTION;
    INSERT INTO dev_curated.etl_run_log
    VALUES (v_run_id, 'load_daily_card_summary', p_run_date, 'FAILED', 0,
            @@error.message, v_started, CURRENT_TIMESTAMP());
    RAISE USING MESSAGE = @@error.message;
  END;
END;

-- 4) Run it: a normal day, then a day with an impossible minimum so it fails.
CALL dev_curated.load_daily_card_summary(DATE '2026-03-15', 1000);
CALL dev_curated.load_daily_card_summary(DATE '2026-03-16', 99999999);   -- fails on purpose

-- 5) Backfill a week with a loop.
BEGIN
  DECLARE d DATE DEFAULT DATE '2026-03-01';
  WHILE d <= DATE '2026-03-07' DO
    CALL dev_curated.load_daily_card_summary(d, 1000);
    SET d = DATE_ADD(d, INTERVAL 1 DAY);
  END WHILE;
END;

-- 6) Read the log.
SELECT run_date, status, rows_written, message, TIMESTAMP_DIFF(ended_at, started_at, SECOND) AS secs
FROM dev_curated.etl_run_log
ORDER BY started_at DESC;
