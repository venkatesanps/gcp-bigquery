-- Lab 2.5 — Find what costs money. Uses INFORMATION_SCHEMA views in the US
-- multi-region (change `region-us` if your datasets live elsewhere).
-- Price assumption: US on-demand list price of $6.25 per TiB (check the current
-- pricing page; the first 1 TiB each month is free).

-- 1) Your 10 most expensive queries in the last 7 days.
SELECT
  job_id,
  user_email,
  creation_time,
  statement_type,
  cache_hit,
  ROUND(total_bytes_billed / POW(1024, 3), 2)              AS gib_billed,
  ROUND(total_bytes_billed / POW(1024, 4) * 6.25, 4)       AS est_cost_usd,
  ROUND(total_slot_ms / 1000 / 60, 1)                      AS slot_minutes,
  LEFT(query, 120)                                         AS query_start
FROM `region-us`.INFORMATION_SCHEMA.JOBS
WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
  AND job_type = 'QUERY'
  AND state = 'DONE'
ORDER BY total_bytes_billed DESC
LIMIT 10;

-- 2) Cost by user and day — the view a platform team builds a dashboard on.
SELECT
  DATE(creation_time)                                      AS day,
  user_email,
  COUNT(*)                                                 AS queries,
  ROUND(SUM(total_bytes_billed) / POW(1024, 4) * 6.25, 2)  AS est_cost_usd,
  ROUND(SUM(total_slot_ms) / 1000 / 3600, 2)               AS slot_hours
FROM `region-us`.INFORMATION_SCHEMA.JOBS
WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)
  AND job_type = 'QUERY'
GROUP BY day, user_email
ORDER BY day DESC, est_cost_usd DESC;

-- 3) Which tables are scanned the most (and by how much)?
SELECT
  CONCAT(rt.dataset_id, '.', rt.table_id)                  AS table_ref,
  COUNT(*)                                                 AS queries,
  ROUND(SUM(j.total_bytes_billed) / POW(1024, 3), 2)       AS gib_billed
FROM `region-us`.INFORMATION_SCHEMA.JOBS AS j,
     UNNEST(j.referenced_tables) AS rt
WHERE j.creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)
  AND j.job_type = 'QUERY'
GROUP BY table_ref
ORDER BY gib_billed DESC
LIMIT 20;

-- 4) Queries that read a lot but returned little: candidates for partition
--    filters, clustering or a materialized view.
SELECT
  job_id,
  ROUND(total_bytes_processed / POW(1024, 3), 2)          AS gib_processed,
  LEFT(query, 160)                                         AS query_start
FROM `region-us`.INFORMATION_SCHEMA.JOBS
WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
  AND job_type = 'QUERY'
  AND statement_type = 'SELECT'
  AND total_bytes_processed > POW(1024, 3)                 -- > 1 GiB
  AND REGEXP_CONTAINS(UPPER(query), r'SELECT\s+\*')
ORDER BY total_bytes_processed DESC;

-- 5) Storage: logical vs physical bytes per table. Use it to decide the
--    dataset storage billing model (logical or physical).
SELECT
  table_schema,
  table_name,
  ROUND(total_logical_bytes / POW(1024, 3), 3)             AS logical_gib,
  ROUND(total_physical_bytes / POW(1024, 3), 3)            AS physical_gib,
  ROUND(time_travel_physical_bytes / POW(1024, 3), 3)      AS time_travel_gib,
  ROUND(SAFE_DIVIDE(total_logical_bytes, total_physical_bytes), 1) AS compression_ratio
FROM `region-us`.INFORMATION_SCHEMA.TABLE_STORAGE
WHERE table_schema IN ('dev_raw', 'dev_curated')
ORDER BY logical_gib DESC;

-- 6) Guardrail: cap what one query may bill. Run with the bq CLI:
--    bq query --use_legacy_sql=false --maximum_bytes_billed=1000000000 'SELECT ...'
--    A query over 1 GB fails instead of running. In the console: More > Query settings.
