-- Lab 2.2 — See partitioning and clustering save bytes.
-- Run each query separately. Before running, note the console estimate
-- ("This query will process ..."). After running, open Job information and note
-- "Bytes billed". Record both in the table in LAB.md. Q3 and Q4 fail on
-- purpose, so select and run one query at a time.

-- Q1: flat table, one day, one category. Expect a full scan of the referenced columns.
SELECT merchant_category, COUNT(*) AS txns, SUM(amount_usd) AS total_usd
FROM dev_raw.card_txn_flat
WHERE DATE(txn_ts) = '2026-03-15'
  AND merchant_category = 'travel'
GROUP BY merchant_category;

-- Q2: partitioned + clustered table, same filter. Expect ~1/365 of Q1, then less
-- again after clustering (the estimate shows only the partition saving).
SELECT merchant_category, COUNT(*) AS txns, SUM(amount_usd) AS total_usd
FROM dev_curated.card_txn
WHERE DATE(txn_ts) = '2026-03-15'
  AND merchant_category = 'travel'
GROUP BY merchant_category;

-- Q3: this FAILS on purpose: require_partition_filter = TRUE rejects it.
SELECT COUNT(*) FROM dev_curated.card_txn WHERE merchant_category = 'travel';

-- Q4: a filter that defeats pruning. FORMAT_TIMESTAMP on the column cannot be
-- mapped to partitions, so this ALSO fails with the "filter that can be used for
-- partition elimination" error, even though it filters on txn_ts. That error is
-- the lesson. Rewrite it so it works (hint: Q2's WHERE clause).
SELECT COUNT(*)
FROM dev_curated.card_txn
WHERE FORMAT_TIMESTAMP('%Y-%m-%d', txn_ts) = '2026-03-15';

-- Q5: SELECT * vs named columns on the same partition. Columnar storage means
-- every extra column is billed.
SELECT * FROM dev_curated.card_txn WHERE DATE(txn_ts) = '2026-03-15';
SELECT txn_id, amount_usd FROM dev_curated.card_txn WHERE DATE(txn_ts) = '2026-03-15';

-- Q6: cluster column order matters. card_id is the SECOND cluster column, so a
-- card-only filter prunes less than a category filter. Compare bytes billed.
SELECT COUNT(*) FROM dev_curated.card_txn
WHERE DATE(txn_ts) BETWEEN '2026-03-01' AND '2026-03-31' AND card_id = 'C0001234';

SELECT COUNT(*) FROM dev_curated.card_txn
WHERE DATE(txn_ts) BETWEEN '2026-03-01' AND '2026-03-31' AND merchant_category = 'fuel';
