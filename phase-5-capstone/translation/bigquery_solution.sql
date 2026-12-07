-- One possible BigQuery translation of legacy_oracle.sql. Try your own first.
--
-- Translation notes
--   Row-by-row cursor + MERGE per row  -> ONE set-based MERGE (faster, cheaper, atomic)
--   NVL(x, 0)                          -> IFNULL(x, 0)  (or COALESCE)
--   DECODE(s, 'A', x, 0)               -> IF(s = 'A', x, 0)  or CASE
--   TRUNC(d, 'MM')                     -> DATE_TRUNC(d, MONTH)
--   ADD_MONTHS(d, 1)                   -> DATE_ADD(d, INTERVAL 1 MONTH)
--   SYSDATE                            -> CURRENT_DATETIME() / CURRENT_TIMESTAMP()
--   ROWNUM <= 10 after ORDER BY        -> ORDER BY ... LIMIT 10
--   WHEN MATCHED ... DELETE WHERE      -> a separate WHEN MATCHED AND <cond> THEN DELETE clause
--   COMMIT every 1,000 rows            -> not needed: each statement is atomic; use
--                                         BEGIN TRANSACTION for multi-statement atomicity
--   EXCEPTION WHEN OTHERS / SQLERRM    -> EXCEPTION WHEN ERROR / @@error.message
--   DBMS_OUTPUT                        -> SELECT (the result shows in the job output)
--   autonomous-transaction log_run     -> INSERT into a log table in the EXCEPTION block
--                                         after ROLLBACK (see phase 2 lab 2.7)

CREATE TABLE IF NOT EXISTS mig_curated.customer_monthly_spend (
  customer_id     INT64,
  spend_month     DATE,
  state           STRING,
  posted_amount   NUMERIC,
  declined_count  INT64,
  txn_count       INT64,
  spend_band      STRING,
  last_txn_ts     DATETIME,
  updated_at      TIMESTAMP
)
PARTITION BY spend_month
CLUSTER BY customer_id;

CREATE TABLE IF NOT EXISTS mig_audit.etl_run_log (
  proc_name STRING, run_month DATE, status STRING, rows_affected INT64,
  message STRING, logged_at TIMESTAMP
);

CREATE OR REPLACE PROCEDURE mig_curated.refine_customer_monthly_spend(p_month DATE)
BEGIN
  DECLARE v_month_start DATE DEFAULT DATE_TRUNC(p_month, MONTH);
  DECLARE v_month_end   DATE DEFAULT DATE_ADD(DATE_TRUNC(p_month, MONTH), INTERVAL 1 MONTH);
  DECLARE v_rows        INT64 DEFAULT 0;

  BEGIN
    BEGIN TRANSACTION;

    MERGE mig_curated.customer_monthly_spend AS tgt
    USING (
      SELECT
        c.customer_id,
        c.state,
        IFNULL(SUM(IF(t.status = 'POSTED', t.amount, 0)), 0)  AS posted_amount,
        COUNTIF(t.status = 'DECLINED')                         AS declined_count,
        COUNT(t.txn_id)                                        AS txn_count,
        MAX(t.txn_ts)                                          AS last_txn_ts
      FROM mig_curated.customers AS c
      JOIN mig_curated.transactions AS t
        ON t.customer_id = c.customer_id
      WHERE t.txn_date >= v_month_start
        AND t.txn_date <  v_month_end
      GROUP BY c.customer_id, c.state
    ) AS src
    ON tgt.customer_id = src.customer_id
   AND tgt.spend_month = v_month_start
    WHEN MATCHED AND src.txn_count = 0 THEN
      DELETE
    WHEN MATCHED THEN
      UPDATE SET
        posted_amount  = src.posted_amount,
        declined_count = src.declined_count,
        txn_count      = src.txn_count,
        spend_band     = CASE WHEN src.posted_amount >= 10000 THEN 'HIGH'
                              WHEN src.posted_amount >= 1000  THEN 'MEDIUM'
                              ELSE 'LOW' END,
        last_txn_ts    = src.last_txn_ts,
        updated_at     = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN
      INSERT (customer_id, spend_month, state, posted_amount, declined_count, txn_count,
              spend_band, last_txn_ts, updated_at)
      VALUES (src.customer_id, v_month_start, src.state, src.posted_amount, src.declined_count,
              src.txn_count,
              CASE WHEN src.posted_amount >= 10000 THEN 'HIGH'
                   WHEN src.posted_amount >= 1000  THEN 'MEDIUM'
                   ELSE 'LOW' END,
              src.last_txn_ts, CURRENT_TIMESTAMP());

    SET v_rows = @@row_count;
    COMMIT TRANSACTION;

    INSERT INTO mig_audit.etl_run_log
    VALUES ('refine_customer_monthly_spend', v_month_start, 'SUCCESS', v_rows, NULL, CURRENT_TIMESTAMP());

    -- Top 10 spenders (replaces DBMS_OUTPUT)
    SELECT customer_id, posted_amount
    FROM mig_curated.customer_monthly_spend
    WHERE spend_month = v_month_start
    ORDER BY posted_amount DESC
    LIMIT 10;

  EXCEPTION WHEN ERROR THEN
    ROLLBACK TRANSACTION;
    INSERT INTO mig_audit.etl_run_log
    VALUES ('refine_customer_monthly_spend', v_month_start, 'FAILED', v_rows, @@error.message, CURRENT_TIMESTAMP());
    RAISE USING MESSAGE = @@error.message;
  END;
END;

-- Run it for March 2026:
-- CALL mig_curated.refine_customer_monthly_spend(DATE '2026-03-15');

-- Reconcile it the way the capstone does: the monthly table must equal the base table.
-- SELECT
--   (SELECT SUM(posted_amount) FROM mig_curated.customer_monthly_spend WHERE spend_month = '2026-03-01') AS refined,
--   (SELECT SUM(amount) FROM mig_curated.transactions
--     WHERE txn_date BETWEEN '2026-03-01' AND '2026-03-31' AND status = 'POSTED') AS base;
