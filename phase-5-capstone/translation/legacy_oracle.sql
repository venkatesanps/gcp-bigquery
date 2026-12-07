-- Translation exercise: a typical legacy Oracle PL/SQL "refiner" procedure.
-- Rewrite it for BigQuery WITHOUT looking at bigquery_solution.sql first.
-- It runs against the capstone's migrated tables (customers, transactions).
--
-- Things to notice and translate:
--   NVL, DECODE, TRUNC(date, 'MM'), ADD_MONTHS, ROWNUM, SYSDATE
--   a cursor FOR loop doing row-by-row work (replace with set-based SQL)
--   MERGE with a DELETE clause inside WHEN MATCHED (not supported in BigQuery)
--   COMMIT inside the procedure, EXCEPTION WHEN OTHERS, SQLERRM, DBMS_OUTPUT
--   an autonomous-transaction logging procedure

CREATE OR REPLACE PROCEDURE refine_customer_monthly_spend (p_month IN DATE) AS
  v_month_start DATE := TRUNC(p_month, 'MM');
  v_month_end   DATE := ADD_MONTHS(TRUNC(p_month, 'MM'), 1);
  v_rows        NUMBER := 0;

  CURSOR c_spend IS
    SELECT c.customer_id,
           c.state,
           SUM(DECODE(t.status, 'POSTED', t.amount, 0))   AS posted_amount,
           SUM(DECODE(t.status, 'DECLINED', 1, 0))        AS declined_count,
           COUNT(*)                                        AS txn_count,
           MAX(t.txn_ts)                                   AS last_txn_ts
    FROM   customers c
    JOIN   transactions t ON t.customer_id = c.customer_id
    WHERE  t.txn_date >= v_month_start
    AND    t.txn_date <  v_month_end
    GROUP  BY c.customer_id, c.state;
BEGIN
  FOR r IN c_spend LOOP
    MERGE INTO customer_monthly_spend tgt
    USING (SELECT r.customer_id AS customer_id FROM dual) src
    ON (tgt.customer_id = src.customer_id AND tgt.spend_month = v_month_start)
    WHEN MATCHED THEN
      UPDATE SET tgt.posted_amount  = NVL(r.posted_amount, 0),
                 tgt.declined_count = r.declined_count,
                 tgt.txn_count      = r.txn_count,
                 tgt.spend_band     = CASE WHEN NVL(r.posted_amount, 0) >= 10000 THEN 'HIGH'
                                           WHEN NVL(r.posted_amount, 0) >= 1000  THEN 'MEDIUM'
                                           ELSE 'LOW' END,
                 tgt.updated_at     = SYSDATE
      DELETE WHERE r.txn_count = 0
    WHEN NOT MATCHED THEN
      INSERT (customer_id, spend_month, state, posted_amount, declined_count, txn_count,
              spend_band, last_txn_ts, updated_at)
      VALUES (r.customer_id, v_month_start, r.state, NVL(r.posted_amount, 0), r.declined_count,
              r.txn_count,
              CASE WHEN NVL(r.posted_amount, 0) >= 10000 THEN 'HIGH'
                   WHEN NVL(r.posted_amount, 0) >= 1000  THEN 'MEDIUM'
                   ELSE 'LOW' END,
              r.last_txn_ts, SYSDATE);
    v_rows := v_rows + 1;
    IF MOD(v_rows, 1000) = 0 THEN
      COMMIT;
    END IF;
  END LOOP;
  COMMIT;

  -- Top 10 spenders of the month for the operations report
  FOR top IN (SELECT * FROM (SELECT customer_id, posted_amount
                             FROM customer_monthly_spend
                             WHERE spend_month = v_month_start
                             ORDER BY posted_amount DESC)
              WHERE ROWNUM <= 10) LOOP
    DBMS_OUTPUT.PUT_LINE(top.customer_id || ': ' || top.posted_amount);
  END LOOP;

  log_run('refine_customer_monthly_spend', v_month_start, 'SUCCESS', v_rows, NULL);
EXCEPTION
  WHEN OTHERS THEN
    ROLLBACK;
    log_run('refine_customer_monthly_spend', v_month_start, 'FAILED', v_rows, SQLERRM);
    RAISE;
END refine_customer_monthly_spend;
/
