-- Lab 2.3 — Nested and repeated fields (STRUCT / ARRAY), UNNEST, QUALIFY.

-- 1) Build a card-level table with the last 20 transactions nested inside each row.
--    One row per card instead of a separate child table: no join to read them.
CREATE OR REPLACE TABLE dev_curated.card_profile
CLUSTER BY card_id AS
SELECT
  card_id,
  COUNT(*)                                    AS txn_count,
  ROUND(SUM(amount_usd), 2)                   AS total_usd,
  STRUCT(
    MIN(txn_ts) AS first_txn_ts,
    MAX(txn_ts) AS last_txn_ts
  )                                           AS activity,
  ARRAY_AGG(
    STRUCT(txn_id, txn_ts, merchant_category, amount_usd, status)
    ORDER BY txn_ts DESC
    LIMIT 20
  )                                           AS recent_txns
FROM dev_curated.card_txn
WHERE DATE(txn_ts) BETWEEN '2026-01-01' AND '2026-12-31'
GROUP BY card_id;

-- 2) Look at the schema: RECORD columns, REPEATED mode.
SELECT column_name, data_type
FROM dev_curated.INFORMATION_SCHEMA.COLUMNS
WHERE table_name = 'card_profile';

-- 3) Read nested data: dot notation for STRUCT, UNNEST for ARRAY.
SELECT
  card_id,
  activity.last_txn_ts,
  t.txn_id,
  t.amount_usd
FROM dev_curated.card_profile, UNNEST(recent_txns) AS t
WHERE t.merchant_category = 'travel'
  AND t.amount_usd > 300
LIMIT 50;

-- 4) Filter on the array without flattening the result: EXISTS over UNNEST.
SELECT card_id, txn_count
FROM dev_curated.card_profile
WHERE EXISTS (
  SELECT 1 FROM UNNEST(recent_txns) AS t WHERE t.status = 'DECLINED'
)
LIMIT 50;

-- 5) Array functions.
SELECT
  card_id,
  ARRAY_LENGTH(recent_txns)                                              AS n,
  (SELECT ROUND(AVG(t.amount_usd), 2) FROM UNNEST(recent_txns) AS t)     AS avg_recent_usd,
  recent_txns[SAFE_OFFSET(0)].txn_ts                                     AS latest_ts
FROM dev_curated.card_profile
LIMIT 20;

-- 6) QUALIFY: latest transaction per card without a subquery.
SELECT card_id, txn_id, txn_ts, amount_usd
FROM dev_curated.card_txn
WHERE DATE(txn_ts) BETWEEN '2026-06-01' AND '2026-06-30'
QUALIFY ROW_NUMBER() OVER (PARTITION BY card_id ORDER BY txn_ts DESC) = 1
LIMIT 100;

-- 7) Window functions: running total and 7-day moving count per card.
SELECT
  card_id,
  txn_ts,
  amount_usd,
  SUM(amount_usd) OVER (PARTITION BY card_id ORDER BY txn_ts)                         AS running_usd,
  COUNT(*) OVER (
    PARTITION BY card_id ORDER BY UNIX_SECONDS(txn_ts)
    RANGE BETWEEN 604800 PRECEDING AND CURRENT ROW
  )                                                                                   AS txns_last_7d
FROM dev_curated.card_txn
WHERE DATE(txn_ts) BETWEEN '2026-06-01' AND '2026-06-30'
  AND card_id IN ('C0000001', 'C0000002', 'C0000003')
ORDER BY card_id, txn_ts;

-- 8) JSON: semi-structured data, the VARIANT equivalent.
WITH events AS (
  SELECT JSON '{"txn_id":"T1","device":{"os":"ios","app":"5.2"},"tags":["contactless","intl"]}' AS payload
)
SELECT
  JSON_VALUE(payload, '$.txn_id')         AS txn_id,
  JSON_VALUE(payload, '$.device.os')      AS os,
  tag
FROM events, UNNEST(JSON_VALUE_ARRAY(payload, '$.tags')) AS tag;
