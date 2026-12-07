-- Lab 2.1 — Generate 5 million synthetic card transactions.
-- Runs in the project gcloud/console points at; uses the dev_raw and dev_curated
-- datasets from Phase 1. Cost: ~0 bytes scanned (generated data); ~0.5 GB stored.

-- 1) A flat, unpartitioned copy: the "before" table for cost comparisons.
CREATE OR REPLACE TABLE dev_raw.card_txn_flat AS
SELECT
  FORMAT('T%010d', (a - 1) * 1000 + b)                                        AS txn_id,
  FORMAT('C%07d', CAST(FLOOR(RAND() * 200000) AS INT64))                       AS card_id,
  FORMAT('M%06d', CAST(FLOOR(RAND() * 20000) AS INT64))                        AS merchant_id,
  ['grocery', 'fuel', 'travel', 'dining', 'online', 'utilities', 'healthcare', 'entertainment']
    [OFFSET(CAST(FLOOR(RAND() * 8) AS INT64))]                                 AS merchant_category,
  ['TX', 'NC', 'CA', 'NY', 'FL', 'AZ', 'IL', 'GA']
    [OFFSET(CAST(FLOOR(RAND() * 8) AS INT64))]                                 AS state,
  ROUND(EXP(RAND() * 6), 2)                                                    AS amount_usd,
  TIMESTAMP_ADD(TIMESTAMP '2026-01-01 00:00:00+00',
                INTERVAL CAST(FLOOR(RAND() * 365 * 86400) AS INT64) SECOND)    AS txn_ts,
  IF(RAND() < 0.02, 'DECLINED', 'APPROVED')                                    AS status,
  RAND() < 0.001                                                               AS is_fraud,
  CURRENT_TIMESTAMP()                                                          AS loaded_at
FROM UNNEST(GENERATE_ARRAY(1, 5000)) AS a
CROSS JOIN UNNEST(GENERATE_ARRAY(1, 1000)) AS b;

-- 2) The same data, partitioned by day and clustered: the "after" table.
CREATE OR REPLACE TABLE dev_curated.card_txn
PARTITION BY DATE(txn_ts)
CLUSTER BY merchant_category, card_id
OPTIONS (
  require_partition_filter = TRUE,
  description = 'Synthetic card transactions, partitioned by txn date, clustered by category and card'
) AS
SELECT * FROM dev_raw.card_txn_flat;

-- 3) Check what you built.
SELECT
  table_name,
  partition_id,
  total_rows,
  ROUND(total_logical_bytes / POW(1024, 2), 1) AS logical_mb
FROM dev_curated.INFORMATION_SCHEMA.PARTITIONS
WHERE table_name = 'card_txn'
ORDER BY partition_id
LIMIT 10;
