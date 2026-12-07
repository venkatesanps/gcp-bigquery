-- Create the pipeline's tables up front, so checks never fail on "table not found"
-- (a batch load with zero dead letters would otherwise never create that table).

CREATE TABLE IF NOT EXISTS dev_raw.card_txn_stream (
  txn_id STRING, card_id STRING, merchant_id STRING, merchant_category STRING, state STRING,
  amount_usd FLOAT64, status STRING, event_ts TIMESTAMP, ingest_ts TIMESTAMP
)
PARTITION BY DATE(event_ts)
CLUSTER BY merchant_category, card_id;

CREATE TABLE IF NOT EXISTS dev_raw.card_txn_batch
LIKE dev_raw.card_txn_stream;

CREATE TABLE IF NOT EXISTS dev_raw.card_txn_dead_letter (
  raw STRING, error STRING, received_at TIMESTAMP
)
PARTITION BY DATE(received_at);

CREATE TABLE IF NOT EXISTS dev_curated.card_txn_5min (
  window_start TIMESTAMP, window_end TIMESTAMP, merchant_category STRING, txns INT64,
  total_usd FLOAT64, declined_txns INT64, pane_timing STRING, pane_index INT64,
  is_last_pane BOOL, emitted_at TIMESTAMP
)
PARTITION BY DATE(window_start)
CLUSTER BY merchant_category;

CREATE TABLE IF NOT EXISTS dev_curated.card_txn_5min_batch
LIKE dev_curated.card_txn_5min;

-- Late panes write a second, updated row for the same window. Consumers read the
-- latest pane per window through this view.
CREATE OR REPLACE VIEW dev_curated.v_card_txn_5min_latest AS
SELECT * EXCEPT (rn)
FROM (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY window_start, merchant_category ORDER BY pane_index DESC
  ) AS rn
  FROM dev_curated.card_txn_5min
)
WHERE rn = 1;
