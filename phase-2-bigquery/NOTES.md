# Phase 2 — BigQuery deep dive (weeks 3–5)

Goal: design, load, tune and cost-control BigQuery the way you do Snowflake today.

---

## 1. Architecture in one picture

```
           SQL  ──►  Dremel query engine  (compute, measured in SLOTS)
                         │   petabit network (Jupiter) — shuffle in memory
                         ▼
           Colossus distributed storage — columnar "Capacitor" format
```

- **Storage and compute are separate**, like Snowflake. Unlike Snowflake, there is **no warehouse to size, start or suspend**. Compute is a shared pool of slots (a slot ≈ a unit of CPU + memory + network).
- **Columnar**: you pay for (on-demand) and read only the columns you select. `SELECT *` is the most common cost mistake.
- **Datasets** are the container (≈ Snowflake schema), and each dataset has a **location** (region like `us-central1`, or multi-region `US`/`EU`). You cannot join across locations.
- **Project = billing and job boundary**; datasets in one project can be queried from another project's jobs.

| Snowflake | BigQuery |
| --- | --- |
| Account | Organization / project |
| Database | Project |
| Schema | Dataset |
| Virtual warehouse | Slots (on-demand pool or a reservation) |
| Micro-partitions (automatic) | Storage blocks (automatic) + **partitioning** and **clustering** you choose |
| Clustering key | Clustering columns (up to 4) |
| Time Travel (up to 90 days on Enterprise) | Time travel (2–7 days, set per dataset) + 7-day fail-safe |
| Zero-copy clone | Table clone, table snapshot |
| Streams + Tasks | Change history (APPENDS/CHANGES functions), scheduled queries, Dataform |
| Snowpipe | Storage Write API, Pub/Sub BigQuery subscription, Data Transfer Service |
| Secure views / row access policies / masking | Authorized views, row access policies, policy tags + data masking |

## 2. Pricing (know this cold for interviews)

**Compute — two models:**

1. **On-demand:** pay per TiB scanned. US list price is $6.25 per TiB; the first 1 TiB per month is free. Minimum 10 MB per table referenced. Cached results are free.
2. **Capacity (Editions):** Standard, Enterprise, Enterprise Plus. Pay per **slot-hour**, with **reservations** and **autoscaling** (baseline + max slots). Commitments (1 or 3 years) lower the price. Banks land on Enterprise or Enterprise Plus because **Standard edition has no VPC Service Controls, no CMEK, no BigQuery ML, no row/column-level security or data masking, no BI Engine, and cannot create materialized views**. Enterprise Plus adds managed disaster recovery. On-demand projects get the security features too.

Decision rule: spiky, small, or unpredictable workloads → on-demand. Steady heavy workloads or a need for a fixed budget → Editions reservation. Many enterprises mix: reservations for production pipelines, on-demand projects for ad hoc analysts.

**Storage:** active vs long-term (a table or partition not modified for 90 days drops to about half price automatically). Billing model per dataset: **logical** (uncompressed bytes) or **physical** (compressed bytes, but you also pay for time travel/fail-safe bytes). Highly compressible data is often cheaper on physical.

**Free tier:** 10 GiB storage and 1 TiB queries per month, every month.

**Always estimate before running:**
```bash
bq query --use_legacy_sql=false --dry_run 'SELECT ...'
```
The console shows the same estimate top-right ("This query will process X GB").

## 3. Table design

### Partitioning — divides a table into segments; queries that filter on the partition column skip the rest (pruning)
- **Time-unit column:** `PARTITION BY DATE(txn_ts)` (or `TIMESTAMP_TRUNC(ts, HOUR|MONTH|YEAR)`)
- **Ingestion time:** `PARTITION BY _PARTITIONDATE` — when the source has no reliable date
- **Integer range:** `PARTITION BY RANGE_BUCKET(customer_id, GENERATE_ARRAY(0, 1000000, 10000))`
- Limit: 10,000 partitions per table. Daily partitions for ~27 years.
- Options: `partition_expiration_days` (auto-delete old data), `require_partition_filter = TRUE` (reject queries that would scan everything — turn on for big fact tables).

### Clustering — sorts data within each partition by up to 4 columns
- Prunes blocks when you filter or aggregate on the cluster columns, **in order** (filter on column 1 helps most).
- BigQuery re-clusters automatically in the background at no charge.
- Cost estimate (dry run) does **not** show clustering savings; the actual bytes billed will be lower.

### When to use which
| Situation | Choice |
| --- | --- |
| Most queries filter on a date range | Partition by that date |
| Filters on high-cardinality IDs (card_id, account_id) | Cluster on them |
| Both | Partition by date, cluster by the IDs — the default for fact tables |
| Small table (< 1 GB) | Neither; clustering only |
| Need > 10,000 partitions | Coarser partition (month) + clustering |

## 4. Loading data

| Method | When | Cost |
| --- | --- | --- |
| `bq load` / LOAD DATA from GCS | Batch files | Load jobs are free (shared slot pool) |
| External tables / **BigLake** tables | Query files in GCS in place; BigLake adds fine-grained security | Pay for scan |
| **Storage Write API** | Streaming or high-throughput batch from code (Dataflow, Spark, Java/Python) | Low per-GB charge, exactly-once with committed streams |
| Pub/Sub **BigQuery subscription** | Stream messages straight to a table, no code | Pub/Sub + write charges |
| **Data Transfer Service** | Scheduled loads from S3, Azure, SaaS, other warehouses (including Teradata/Redshift migration) | Mostly free for Google sources |
| Legacy `insertAll` streaming | Old code only | Higher per-GB |

File formats: **Avro and Parquet** beat CSV (schema included, compressed, parallel). Avro is fastest for loads.

## 5. SQL you will use that differs from Snowflake

```sql
-- Arrays and structs (nested, repeated fields)
SELECT card_id, t.amount_usd
FROM cards, UNNEST(txns) AS t;                      -- flatten (like LATERAL FLATTEN)

SELECT card_id, ARRAY_AGG(STRUCT(txn_id, amount_usd) ORDER BY txn_ts DESC LIMIT 5) AS last5
FROM txn GROUP BY card_id;                          -- build nested

-- QUALIFY works like Snowflake
SELECT * FROM txn
QUALIFY ROW_NUMBER() OVER (PARTITION BY card_id ORDER BY txn_ts DESC) = 1;

-- Safe functions instead of TRY_
SELECT SAFE_CAST(x AS INT64), SAFE_DIVIDE(a, b);

-- Dates
DATE_TRUNC(d, MONTH), DATE_DIFF(d1, d2, DAY), FORMAT_DATE('%Y-%m', d), PARSE_DATE('%Y%m%d', s)

-- Procedural scripting (closest thing to PL/SQL)
DECLARE run_date DATE DEFAULT CURRENT_DATE();
BEGIN ... EXCEPTION WHEN ERROR THEN SELECT @@error.message; END;
CREATE OR REPLACE PROCEDURE ds.proc(p DATE) BEGIN ... END;

-- Metadata
SELECT * FROM `region-us`.INFORMATION_SCHEMA.JOBS WHERE creation_time > ...;
SELECT * FROM ds.INFORMATION_SCHEMA.COLUMNS;
```

Identifiers use backticks: `` `project.dataset.table` ``. Types: `INT64`, `FLOAT64`, `NUMERIC` (38,9), `BIGNUMERIC`, `STRING`, `BYTES`, `JSON`, `GEOGRAPHY`, `DATETIME` (no zone) vs `TIMESTAMP` (UTC instant).

## 6. Performance checklist

1. Select only needed columns.
2. Filter on partition column first, then cluster columns.
3. Filter early, aggregate before joining big tables.
4. Put the largest table first in a join; BigQuery broadcasts small tables automatically.
5. Avoid `ORDER BY` without `LIMIT` on huge results.
6. Use `APPROX_COUNT_DISTINCT` where exact is not required.
7. **Materialized views** for repeated aggregations — BigQuery rewrites matching queries to use them.
8. **Search indexes** for needle-in-haystack lookups on text/IDs.
9. **BI Engine** for sub-second dashboards.
10. Read the **execution graph** (console → query → Execution details): look for skew (one worker far slower), large shuffle, and stages that read far more rows than they output.

## 7. Modeling

- Star schemas work fine. BigQuery also rewards **denormalizing with nested/repeated fields** (e.g. an order row with an array of line items) because it avoids a join and stores the child rows next to the parent.
- Rule of thumb: dimension < 10 GB and changes often → keep separate and join; one-to-many that is always read together → nest it.
- SCD Type 2 is done with `MERGE` (lab 04).

## 8. Dataform (≈ dbt, built into BigQuery)

- SQLX files: SQL plus a `config {}` block (type: table, view, incremental, assertion, operations, declaration).
- `${ref("table")}` builds the dependency graph; `${self()}` and `incremental()` handle incremental loads.
- Built-in assertions: `nonNull`, `uniqueKey`, `rowConditions`.
- Runs from the BigQuery console (Dataform repositories, Git-connected), on a schedule (workflow configurations), or from Airflow.
- Your Snowflake "refiner" scripts map to incremental Dataform tables with assertions.

## 9. Awareness level

- **BigQuery ML:** `CREATE MODEL ... OPTIONS(model_type='logistic_reg')` and `ML.PREDICT` in SQL.
- **Gemini in BigQuery:** SQL generation, explanation, data insights; AI functions over table data.
- **Omni:** query data in AWS S3 / Azure from BigQuery — relevant to multi-cloud banks.

## Self-check

1. A 2 TB table partitioned by day and clustered by `card_id`: a query filters on one day and one card. Roughly how much is billed, and why does the dry run show more?
2. When would you choose physical storage billing?
3. Your team runs 300 analysts on ad hoc queries and 40 nightly pipelines. Propose a pricing setup.
4. What does `require_partition_filter` protect against?
5. Snowflake Time Travel is set to 30 days in your current platform. What changes on BigQuery, and how would you meet a 30-day restore requirement?
6. Translate `LATERAL FLATTEN(input => v:items)` to BigQuery.

<details><summary>Answers</summary>

1. About one day's partition (~2 TB / 365 ≈ 5.5 GB) or less after clustering prunes blocks; dry run only accounts for partition pruning, not clustering.
2. When data compresses well (logs, repetitive strings) and time-travel churn is low.
3. Editions reservation (baseline + autoscale) for pipelines in a "prod" admin project; analysts in on-demand projects with custom per-user/per-project quotas, or a separate smaller reservation; INFORMATION_SCHEMA.JOBS monitoring.
4. Accidental full scans of large partitioned tables (cost and slot burn).
5. Max 7 days time travel + 7 days fail-safe (not user-accessible). Use scheduled **table snapshots** (daily, with 30-day expiration) or export to GCS.
6. `FROM t, UNNEST(JSON_QUERY_ARRAY(v, '$.items')) AS item` for JSON, or `UNNEST(items)` for a native ARRAY column.
</details>
