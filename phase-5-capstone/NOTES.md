# Phase 5 — Capstone and certification (weeks 11–12)

Two outputs: a public capstone repo that mirrors the Wells Fargo migration and platform postings, and the Professional Data Engineer exam booked or passed.

---

## 1. The exam at a glance

- 2 hours, 40–50 multiple choice and multiple select questions, $200, valid 2 years; online-proctored or at a test center.
- Five domains: designing data processing systems · ingesting and processing data · storing data · preparing and using data for analysis · maintaining and automating data workloads.
- Questions are scenarios: "a company needs X with constraint Y — what do you do?" Two answers usually work; pick the one that is **managed, least operational effort, and meets every stated constraint** (cost, latency, security, region).
- Read the official exam guide for current product names. Google renamed several products in 2025–2026 (Knowledge Catalog, Managed Service for Apache Airflow / Spark); the exam page says it will be updated for branding, so learn both names.

## 2. Service selection cheat sheet

### Storage
| Need | Choose | Not |
| --- | --- | --- |
| Analytics over TB–PB with SQL | BigQuery | Cloud SQL |
| Millisecond key lookups, huge scale, time series | Bigtable | BigQuery |
| Global relational with strong consistency | Spanner | Cloud SQL |
| Regional relational / lift and shift OLTP (Postgres, MySQL, SQL Server) | Cloud SQL or AlloyDB (Postgres, high performance) | Spanner unless global |
| Document data for apps | Firestore | Bigtable |
| Files, data lake, archives | Cloud Storage | — |
| Query lake files with fine-grained security, open formats (Iceberg) | BigLake | plain external tables |

### Processing
| Need | Choose |
| --- | --- |
| New batch or streaming pipeline, autoscaling, exactly-once | Dataflow (Beam) |
| Existing Spark/Hadoop code, Spark skills | Managed Service for Apache Spark (Dataproc), serverless batches first |
| SQL transformations inside the warehouse | BigQuery SQL + Dataform (or dbt) |
| Visual, low-code ETL with connectors | Cloud Data Fusion |
| Data cleaning by analysts | BigQuery data preparation |
| Event-driven small tasks | Cloud Run functions |

### Ingestion
| Need | Choose |
| --- | --- |
| Messaging / event stream | Pub/Sub |
| Raw stream straight to a table | Pub/Sub BigQuery subscription |
| Scheduled loads from SaaS, S3, Azure, Teradata, Redshift | BigQuery Data Transfer Service |
| Large file copies between clouds or from on-prem | Storage Transfer Service / Transfer Appliance (offline, PB scale) |
| Database change data capture | Datastream (Oracle, MySQL, Postgres, SQL Server → BigQuery / GCS) |

### Orchestration
| Need | Choose |
| --- | --- |
| Complex DAGs across many services, Python | Managed Service for Apache Airflow (Composer) |
| Simple SQL on a schedule | BigQuery scheduled queries |
| Dataform SQL workflows | Dataform workflow configurations |
| Lightweight service calls | Workflows + Cloud Scheduler |

### Exam "tells"
- "Minimal operational overhead" → serverless/managed (BigQuery, Dataflow, serverless Spark, Pub/Sub).
- "Existing Hadoop/Spark jobs, quickly" → Dataproc / managed Spark.
- "Sub-10 ms reads at scale" → Bigtable. "Global ACID" → Spanner.
- "Exfiltration" → VPC Service Controls. "Who controls the key" → CMEK. "PII in columns" → policy tags + masking; "discover PII" → Sensitive Data Protection.
- "Late data", "out of order" → event-time windows, watermarks, allowed lateness.
- "Replicate an on-prem Oracle database continuously" → Datastream.
- "Cost spike from queries" → partitioning/clustering, `require_partition_filter`, custom quotas, reservations.

## 3. Capstone design

```
Legacy DB (Oracle / Postgres / SQLite)
   │  python -m migrate run --config tables.yaml --all --run-date D
   ▼
extract.py   ── typed Parquet + manifest.json (source metrics) ──►  gs://bucket/migration/<table>/run_date=D/
   ▼
load.py      ── LOAD to mig_raw.<table>_stage (WRITE_TRUNCATE, explicit schema)
             ── CREATE mig_curated.<table> IF NOT EXISTS (partition/cluster from config)
             ── guard: empty stage on a full table = stop
             ── MERGE stage → curated (generated SQL; full: delete missing; incremental: day-scoped)
   ▼
reconcile.py ── target metrics in BigQuery vs manifest ──► mig_audit.recon_results, exit 1 on FAIL
```

Design choices worth explaining in an interview:
1. **Config, not code:** a new table is a YAML block — the "reusable frameworks, not one-off pipelines" language in the postings.
2. **Types are explicit:** Oracle DATE → DATETIME (it carries a time), NUMBER(p,s) → NUMERIC/BIGNUMERIC by precision, never FLOAT for money.
3. **Idempotent:** stage truncated per run; MERGE keyed on primary key; reruns produce the same result.
4. **Safe full refresh:** refuses to MERGE an empty stage, because `WHEN NOT MATCHED BY SOURCE THEN DELETE` would wipe the table.
5. **Reconciliation is first-class:** row counts, distinct keys, sums and null counts per run, stored for audit — what a bank's migration sign-off needs.
6. **Testable without the cloud:** SQLite source and `--local` mode run the whole extract and reconcile path in tests.

Extensions that make it stand out (pick two):
- Airflow DAG with dynamic task mapping over the tables in `tables.yaml`.
- Column-level checksum reconciliation (hash of concatenated columns per key) to catch value drift, not only totals.
- Datastream for CDC instead of daily extracts, with the same reconciliation.
- Policy tags applied from a `pii: true` flag in the YAML.
- Cost note: bytes billed per run from INFORMATION_SCHEMA.JOBS, written beside the recon results.
