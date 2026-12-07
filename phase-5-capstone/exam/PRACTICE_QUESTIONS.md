# Professional Data Engineer — practice questions

30 original scenario questions in the exam's style, grouped by the five exam domains. Answer all of a domain before opening its answers. These are study aids written for this repo, not real exam questions; use the official sample questions and a full practice exam as well.

Score yourself: 25+ correct = book the exam; 20–24 = review the weak domain's NOTES; under 20 = redo that phase's lab.

---

## Domain 1 — Designing data processing systems

**1.** A bank must keep customer data in the US, prevent any copy of BigQuery data to projects outside its data platform, and rotate encryption keys it controls. Which combination meets all three?
- A. Org Policy resource location constraint, VPC Service Controls perimeter, CMEK with a rotation period
- B. IAM conditions, authorized views, Google-managed keys
- C. Org Policy resource location constraint, row access policies, Cloud HSM only
- D. Dataset location set to US, IAM deny policies, customer-supplied keys in each query

**2.** A team ingests 50,000 card events per second and needs per-merchant totals every minute, correct even when events arrive up to 10 minutes late. Which design fits best?
- A. Pub/Sub → BigQuery subscription → scheduled query every minute
- B. Pub/Sub → Dataflow with 1-minute fixed windows, allowed lateness 10 minutes, accumulating late firings → BigQuery
- C. Pub/Sub → Cloud Run function per message → BigQuery DML UPDATE
- D. Pub/Sub → Spark Structured Streaming on a long-running cluster with processing-time windows

**3.** You are moving 400 Spark jobs from an on-premises Hadoop cluster. Deadline is three months; the team knows Spark well. What should you recommend first?
- A. Rewrite all jobs in Apache Beam for Dataflow
- B. Run them on Managed Service for Apache Spark (Dataproc), reading from Cloud Storage instead of HDFS, then modernize selectively
- C. Convert every job to BigQuery SQL
- D. Run them on Compute Engine VMs with self-managed Hadoop

**4.** Analysts in another business unit need daily aggregates from a dataset containing PII. They must never be able to query the base tables. What is the simplest secure option?
- A. Copy aggregates nightly to their project with a scheduled query
- B. Create an authorized view (or authorized dataset) exposing only the aggregates
- C. Grant them BigQuery Data Viewer and ask them to use the aggregate table
- D. Export aggregates to CSV in Cloud Storage

**5.** A pipeline must survive the loss of a single region with no data loss for BigQuery data. Which option addresses this most directly?
- A. Use a multi-region dataset location only
- B. BigQuery managed disaster recovery (cross-region replication with failover), available in Enterprise Plus
- C. Daily table snapshots in the same region
- D. Increase time travel to 7 days

**6.** A data mesh initiative wants each domain team to own its datasets but discover others' data through one catalog with lineage and quality scores. Which service is central?
- A. Knowledge Catalog (Dataplex)
- B. Cloud Asset Inventory
- C. Looker
- D. Artifact Registry

## Domain 2 — Ingesting and processing data

**7.** Messages occasionally fail parsing in your Dataflow streaming job and block progress after repeated retries. What is the recommended pattern?
- A. Catch the exception and drop the record silently
- B. Route failed records to a dead-letter output (table or topic) with the error, and keep processing
- C. Restart the job whenever it stalls
- D. Increase the Pub/Sub ack deadline

**8.** One merchant produces 60% of all events, and the Dataflow job's lag grows while most workers are idle. Best fix?
- A. Increase maxNumWorkers
- B. Use a combiner with hot-key fanout (or add a random sub-key and combine in two stages)
- C. Switch to discarding accumulation mode
- D. Use session windows

**9.** You need to load 20 TB of historical Parquet files from Amazon S3 into BigQuery once, then load new files daily. Least operational effort?
- A. Write a Dataflow pipeline reading S3
- B. BigQuery Data Transfer Service for Amazon S3, scheduled daily
- C. Download with gsutil to a VM and bq load
- D. Storage Transfer Service to GCS, then a Cloud Run function per file

**10.** A DAG reruns for a past date and doubles the target rows. What change makes it idempotent?
- A. Add retries to the task
- B. Replace INSERT with a MERGE keyed on the business key and scoped to the run's partition, or delete-then-insert the partition
- C. Set catchup=False
- D. Use a deferrable sensor

**11.** Raw events must land in BigQuery with no transformation and minimal cost and code. Which is simplest?
- A. Pub/Sub BigQuery subscription
- B. Dataflow template Pub/Sub to BigQuery
- C. Cloud Run service with streaming inserts
- D. Pub/Sub → Cloud Storage → hourly load

**12.** You must deduplicate events that Pub/Sub may deliver more than once before they reach BigQuery. Which approach is correct?
- A. Rely on Pub/Sub default delivery
- B. Use a unique business ID and dedupe in Dataflow (or MERGE/QUALIFY in BigQuery); optionally enable exactly-once delivery on the subscription
- C. Use ordering keys
- D. Increase message retention

## Domain 3 — Storing the data

**13.** A 40 TB transaction table is queried by date range and usually by account_id. Which design minimizes bytes scanned?
- A. Partition by account_id integer range, cluster by date
- B. Partition by transaction date, cluster by account_id
- C. No partitioning, cluster by date and account_id
- D. Shard into one table per day

**14.** Regulators require restoring any table to its state on any day in the last 30 days. BigQuery time travel is set to 7 days. What do you add?
- A. Nothing; fail-safe covers it
- B. Scheduled daily table snapshots with 30-day expiration
- C. A second dataset with time travel set to 30 days
- D. Export to Coldline weekly

**15.** A table's data is highly compressible and rarely rewritten. Which change most likely lowers storage cost?
- A. Switch the dataset to physical (compressed) storage billing
- B. Move to Nearline
- C. Add clustering
- D. Use BigLake tables

**16.** Low-latency key lookups (single-digit ms) on 10 billion rows of customer features at high QPS. Which store?
- A. BigQuery with clustering
- B. Bigtable
- C. Cloud SQL
- D. Cloud Storage

**17.** Global, strongly consistent relational transactions for a payments ledger across regions. Which store?
- A. Spanner
- B. Bigtable
- C. Cloud SQL with read replicas
- D. BigQuery

**18.** Data science wants to query Parquet files in Cloud Storage with row- and column-level security without loading them. Which option?
- A. External tables with signed URLs
- B. BigLake tables
- C. Authorized views on external tables
- D. Load everything into BigQuery first

## Domain 4 — Preparing and using data for analysis

**19.** A dashboard runs the same aggregation over a 5 TB table every few minutes. What reduces cost and latency with least change?
- A. A materialized view (BigQuery rewrites matching queries to use it); add BI Engine for sub-second response
- B. Export results to Cloud SQL
- C. Increase slots
- D. Cache results in Memorystore

**20.** Analysts need to join on customer email without seeing it. What should you configure?
- A. Drop the column
- B. Policy tag with a SHA-256 data masking rule; analysts get Masked Reader
- C. Row access policy
- D. Authorized view with LOWER(email)

**21.** After adding a row access policy for one team, other users report empty results. Why?
- A. Policy tags are blocking them
- B. Once a table has a row access policy, principals not covered by any policy see no rows
- C. The table needs reclustering
- D. Time travel is disabled

**22.** A partner organization needs ongoing read access to a curated dataset, with usage billed to them. Best option?
- A. Export daily to their bucket
- B. BigQuery sharing (Analytics Hub) listing; subscribers query a linked dataset with their own compute
- C. Give them Data Viewer on your project
- D. Email extracts

**23.** Train a simple churn classifier directly where the data lives, with SQL-skilled analysts. Which option?
- A. BigQuery ML `CREATE MODEL ... model_type='logistic_reg'`
- B. Export to Vertex AI custom training only
- C. Dataproc with Spark MLlib
- D. Cloud Run with scikit-learn

## Domain 5 — Maintaining and automating data workloads

**24.** Costs spiked after an analyst ran unfiltered queries. Which controls prevent a repeat? (Choose two in the real exam; pick the best single answer here.)
- A. Custom quotas on query bytes per user per day, plus require_partition_filter on large tables
- B. Delete the analyst's account
- C. Move to Coldline
- D. Turn off the query cache

**25.** Nightly pipelines need predictable cost; ad hoc analysts are spiky. Best compute setup?
- A. All on-demand
- B. Editions reservation with baseline and autoscaling for pipelines; analysts on on-demand (or a smaller separate reservation)
- C. One reservation for everything with no autoscaling
- D. Flat-rate legacy commitments

**26.** You must find which queries consumed the most slots last week. Where do you look?
- A. Cloud Billing reports only
- B. INFORMATION_SCHEMA.JOBS (total_slot_ms, total_bytes_billed by user and query)
- C. Cloud Logging Admin Activity logs
- D. Dataflow job metrics

**27.** A streaming Dataflow job needs a breaking code change. How do you avoid data loss?
- A. Cancel, deploy the new job
- B. Drain the running job, then launch the new job (or update in place if compatible)
- C. Snapshot the Pub/Sub topic and delete the subscription
- D. Pause the subscription

**28.** How should a production pipeline authenticate to BigQuery from GitHub Actions?
- A. A service account JSON key stored as a GitHub secret
- B. Workload Identity Federation with a service account and attribute conditions on the repository
- C. A user's OAuth refresh token
- D. An API key

**29.** You need an alert when the card transactions table has no new data by 07:00. Which approach is most direct?
- A. A check task in Airflow at 07:00 that fails (and alerts) when the day's row count is zero, plus a Cloud Monitoring alert on DAG failure
- B. Manually check each morning
- C. Increase table expiration
- D. Enable time travel

**30.** Who changed the IAM policy on a dataset last month? Where is the answer?
- A. Data Access audit logs
- B. Admin Activity audit logs (exported to BigQuery for long retention)
- C. INFORMATION_SCHEMA.JOBS
- D. Knowledge Catalog lineage

---

<details><summary>Answers and explanations</summary>

| # | Answer | Why |
| --- | --- | --- |
| 1 | A | Location constraint for residency, VPC-SC for exfiltration, CMEK for key control and rotation. |
| 2 | B | Event-time windows with allowed lateness and late firings give correct totals for late data at that scale. |
| 3 | B | Lift and shift Spark to managed Spark quickly; rewrite only where it pays off. |
| 4 | B | Authorized views expose results without base-table access. |
| 5 | B | Managed disaster recovery replicates across regions with failover; multi-region alone is not a DR plan you control. |
| 6 | A | Knowledge Catalog provides catalog, lineage and data quality across domains. |
| 7 | B | Dead-letter pattern keeps the pipeline moving and preserves bad records for repair. |
| 8 | B | Hot key: fan out the combine so one worker is not the bottleneck. |
| 9 | B | Data Transfer Service supports S3 sources on a schedule with no code. |
| 10 | B | MERGE on the business key scoped to the partition, or delete-then-insert, is idempotent. |
| 11 | A | BigQuery subscriptions write messages directly to a table. |
| 12 | B | At-least-once delivery requires dedupe on a business key; exactly-once delivery on the subscription helps for pull consumers. |
| 13 | B | Partition on the range filter column, cluster on the high-cardinality equality filter. |
| 14 | B | Time travel maxes at 7 days; snapshots cover longer windows cheaply. |
| 15 | A | Physical billing charges compressed bytes; good for compressible, stable data. |
| 16 | B | Bigtable is built for millisecond key lookups at high QPS. |
| 17 | A | Spanner offers global strong consistency and relational transactions. |
| 18 | B | BigLake tables apply fine-grained security to files in Cloud Storage. |
| 19 | A | Materialized views with automatic rewrite; BI Engine for interactive speed. |
| 20 | B | SHA-256 masking keeps values joinable but unreadable. |
| 21 | B | Principals not granted by any row access policy see zero rows. |
| 22 | B | Sharing via Analytics Hub: subscribers use their own compute and billing. |
| 23 | A | BigQuery ML trains in SQL where the data lives. |
| 24 | A | Per-user byte quotas and required partition filters stop runaway scans. |
| 25 | B | Reservations with autoscaling for steady pipelines, on-demand for spiky ad hoc use. |
| 26 | B | INFORMATION_SCHEMA.JOBS has slot and byte usage per job. |
| 27 | B | Drain finishes in-flight windows before stopping. |
| 28 | B | Workload Identity Federation avoids long-lived keys. |
| 29 | A | An explicit freshness check task plus alerting on failure. |
| 30 | B | IAM changes are Admin Activity events. |

</details>
