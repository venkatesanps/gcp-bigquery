-- Lab 2.6 — Materialized views, time travel, snapshots and clones.

-- =========================================================================
-- Part A: materialized view for a repeated dashboard aggregation
-- The MV is partitioned on the same date as its base table, which BigQuery
-- requires for partitioned base tables. If creation is refused because of the
-- base table's require_partition_filter option, run
--   ALTER TABLE dev_curated.card_txn SET OPTIONS (require_partition_filter = FALSE);
-- create the MV, then set the option back to TRUE.
-- =========================================================================
CREATE MATERIALIZED VIEW IF NOT EXISTS dev_curated.mv_daily_category
PARTITION BY txn_date
CLUSTER BY merchant_category
OPTIONS (enable_refresh = TRUE, refresh_interval_minutes = 60)
AS
SELECT
  DATE(txn_ts)          AS txn_date,
  merchant_category,
  COUNT(*)              AS txns,
  SUM(amount_usd)       AS total_usd,
  COUNTIF(is_fraud)     AS fraud_txns
FROM dev_curated.card_txn
GROUP BY txn_date, merchant_category;

-- Query the BASE table. BigQuery's smart tuning rewrites it to read the MV.
-- Check Execution details / bytes billed: it should be tiny compared with the
-- same aggregation before the MV existed.
SELECT merchant_category, SUM(total_usd) AS total_usd
FROM (
  SELECT DATE(txn_ts) AS txn_date, merchant_category, SUM(amount_usd) AS total_usd
  FROM dev_curated.card_txn
  WHERE DATE(txn_ts) BETWEEN '2026-04-01' AND '2026-04-30'
  GROUP BY txn_date, merchant_category
)
GROUP BY merchant_category
ORDER BY total_usd DESC;

-- =========================================================================
-- Part B: time travel — read and restore the table as it was before the MERGE
-- =========================================================================
-- Rows as they were 1 hour ago (adjust to just before you ran lab 04):
SELECT status, COUNT(*) AS n
FROM dev_curated.card_txn
  FOR SYSTEM_TIME AS OF TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
WHERE DATE(txn_ts) = '2026-03-15'
GROUP BY status;

-- "Oops" recovery: restore one partition's old state into a side table.
CREATE OR REPLACE TABLE dev_curated.card_txn_restore_20260315 AS
SELECT *
FROM dev_curated.card_txn
  FOR SYSTEM_TIME AS OF TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
WHERE DATE(txn_ts) = '2026-03-15';

-- =========================================================================
-- Part C: snapshots (read-only, cheap, for retention beyond 7 days) and
-- clones (writable copies; you pay only for bytes that diverge)
-- =========================================================================
CREATE SNAPSHOT TABLE IF NOT EXISTS dev_curated.card_txn_snap_daily
CLONE dev_curated.card_txn
OPTIONS (expiration_timestamp = TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 30 DAY));

CREATE TABLE IF NOT EXISTS dev_curated.card_txn_dev_clone
CLONE dev_curated.card_txn;

-- The clone is writable and independent of the source:
DELETE FROM dev_curated.card_txn_dev_clone WHERE DATE(txn_ts) = '2026-01-01';

-- =========================================================================
-- Part D: approximate aggregation
-- =========================================================================
SELECT
  COUNT(DISTINCT card_id)        AS exact_cards,
  APPROX_COUNT_DISTINCT(card_id) AS approx_cards
FROM dev_curated.card_txn
WHERE DATE(txn_ts) BETWEEN '2026-01-01' AND '2026-06-30';
-- Compare slot time in Execution details. On billions of rows the gap is large.

-- Clean up Part C when done:
-- DROP SNAPSHOT TABLE dev_curated.card_txn_snap_daily;
-- DROP TABLE dev_curated.card_txn_dev_clone;
-- DROP TABLE dev_curated.card_txn_restore_20260315;
