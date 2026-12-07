-- Lab 2.4 — Snowflake-style "refiner" patterns in BigQuery: upsert MERGE and SCD Type 2.

-- =========================================================================
-- Part A: incremental upsert into a partitioned fact table
-- =========================================================================

-- A1) Simulate today's delta: 1,000 status corrections to existing rows on
--     2026-03-15, plus 5,000 brand-new transactions on 2026-12-31.
CREATE OR REPLACE TABLE dev_raw.card_txn_delta AS
(
  SELECT
    txn_id, card_id, merchant_id, merchant_category, state, amount_usd, txn_ts,
    'REVERSED' AS status, is_fraud, CURRENT_TIMESTAMP() AS loaded_at
  FROM dev_curated.card_txn
  WHERE DATE(txn_ts) = '2026-03-15'
  LIMIT 1000
)
UNION ALL
(
  SELECT
    FORMAT('N%010d', n)                                         AS txn_id,
    FORMAT('C%07d', CAST(FLOOR(RAND() * 200000) AS INT64))      AS card_id,
    FORMAT('M%06d', CAST(FLOOR(RAND() * 20000) AS INT64))       AS merchant_id,
    'online'                                                    AS merchant_category,
    'TX'                                                        AS state,
    ROUND(EXP(RAND() * 6), 2)                                   AS amount_usd,
    TIMESTAMP_ADD(TIMESTAMP '2026-12-31 00:00:00+00',
                  INTERVAL CAST(FLOOR(RAND() * 86400) AS INT64) SECOND) AS txn_ts,
    'APPROVED'                                                  AS status,
    FALSE                                                       AS is_fraud,
    CURRENT_TIMESTAMP()                                         AS loaded_at
  FROM UNNEST(GENERATE_ARRAY(1, 5000)) AS n
);

-- A2) MERGE. The extra predicate on T.txn_ts lets BigQuery prune target
--     partitions to only the dates present in the delta. Without it the MERGE
--     scans the whole target table. Compare bytes billed with and without it.
--     DECLARE must open a script or a BEGIN block, hence the BEGIN ... END.
BEGIN
  DECLARE delta_dates ARRAY<DATE> DEFAULT (
    SELECT ARRAY_AGG(DISTINCT DATE(txn_ts)) FROM dev_raw.card_txn_delta
  );

  MERGE dev_curated.card_txn AS T
  USING dev_raw.card_txn_delta AS S
  ON  T.txn_id = S.txn_id
  AND DATE(T.txn_ts) IN UNNEST(delta_dates)
  WHEN MATCHED AND T.status != S.status THEN
    UPDATE SET status = S.status, loaded_at = S.loaded_at
  WHEN NOT MATCHED THEN
    INSERT ROW;
END;

-- A3) Verify.
SELECT status, COUNT(*) AS n
FROM dev_curated.card_txn
WHERE DATE(txn_ts) IN ('2026-03-15', '2026-12-31')
GROUP BY status;

-- =========================================================================
-- Part B: SCD Type 2 card dimension
-- =========================================================================

-- B1) Initial load: one current row per card.
CREATE OR REPLACE TABLE dev_curated.dim_card (
  card_sk        STRING    NOT NULL,
  card_id        STRING    NOT NULL,
  credit_limit   NUMERIC,
  risk_tier      STRING,
  valid_from     TIMESTAMP NOT NULL,
  valid_to       TIMESTAMP,
  is_current     BOOL      NOT NULL
)
CLUSTER BY card_id;

INSERT INTO dev_curated.dim_card
SELECT
  GENERATE_UUID(),
  FORMAT('C%07d', n),
  CAST(1000 * (1 + MOD(n, 20)) AS NUMERIC),
  ['LOW', 'MEDIUM', 'HIGH'][OFFSET(MOD(n, 3))],
  TIMESTAMP '2026-01-01 00:00:00+00',
  NULL,
  TRUE
FROM UNNEST(GENERATE_ARRAY(0, 199999)) AS n;

-- B2) Today's source snapshot: 2% of cards had a limit or tier change.
CREATE OR REPLACE TABLE dev_raw.card_master_today AS
SELECT
  card_id,
  IF(MOD(ABS(FARM_FINGERPRINT(card_id)), 50) = 0, credit_limit + 500, credit_limit) AS credit_limit,
  IF(MOD(ABS(FARM_FINGERPRINT(card_id)), 50) = 1, 'HIGH', risk_tier)               AS risk_tier
FROM dev_curated.dim_card
WHERE is_current;

-- B3) SCD2 in one MERGE. The trick: the source is UNIONed with a copy of the
--     changed rows keyed with NULL, so the same MERGE both expires the old
--     version (MATCHED) and inserts the new one (NOT MATCHED).
MERGE dev_curated.dim_card AS T
USING (
  SELECT s.card_id AS merge_key, s.* FROM dev_raw.card_master_today AS s
  UNION ALL
  SELECT CAST(NULL AS STRING) AS merge_key, s.*
  FROM dev_raw.card_master_today AS s
  JOIN dev_curated.dim_card AS d
    ON d.card_id = s.card_id AND d.is_current
  WHERE d.credit_limit != s.credit_limit OR d.risk_tier != s.risk_tier
) AS S
ON T.card_id = S.merge_key AND T.is_current
WHEN MATCHED AND (T.credit_limit != S.credit_limit OR T.risk_tier != S.risk_tier) THEN
  UPDATE SET valid_to = CURRENT_TIMESTAMP(), is_current = FALSE
WHEN NOT MATCHED BY TARGET THEN
  INSERT (card_sk, card_id, credit_limit, risk_tier, valid_from, valid_to, is_current)
  VALUES (GENERATE_UUID(), S.card_id, S.credit_limit, S.risk_tier, CURRENT_TIMESTAMP(), NULL, TRUE);

-- B4) Verify: several thousand cards now have two versions, each with exactly one current.
SELECT
  COUNTIF(is_current)                           AS current_rows,
  COUNTIF(NOT is_current)                       AS expired_rows,
  COUNT(DISTINCT card_id)                       AS cards
FROM dev_curated.dim_card;

SELECT card_id, COUNTIF(is_current) AS current_versions
FROM dev_curated.dim_card
GROUP BY card_id
HAVING current_versions != 1;   -- must return zero rows
