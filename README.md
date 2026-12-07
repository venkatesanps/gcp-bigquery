# GCP and BigQuery for data engineers

A 12-week, hands-on path from AWS/Snowflake to Google Cloud data engineering, built around the skills in current GCP data engineering job postings at large banks: BigQuery, Dataflow/Beam, Spark, Pub/Sub, Airflow, CI/CD, governance, and legacy-to-cloud migration. It ends with a portfolio capstone and the Google Cloud Professional Data Engineer exam.

Every phase has **NOTES.md** (study material with self-check questions) and **LAB.md** (step-by-step labs with runnable code). All data is synthetic.

| Phase | Weeks | Folder | You build |
| --- | --- | --- | --- |
| 1. Foundations | 1–2 | [`phase-1-foundations`](phase-1-foundations) | A least-privilege lab project in Terraform, proven with a probe script |
| 2. BigQuery | 3–5 | [`phase-2-bigquery`](phase-2-bigquery) | 5M-row partitioned table, pruning experiments, MERGE/SCD2, cost audit, procedures, Dataform project |
| 3. Pipelines | 6–8 | [`phase-3-pipelines`](phase-3-pipelines) | Beam pipeline (batch + streaming, late data, dead letters) with tests, Pub/Sub, serverless Spark, Airflow DAG, Cloud Build CI/CD |
| 4. Governance | 9–10 | [`phase-4-governance`](phase-4-governance) | Policy tags + masking, row security, authorized views, CMEK, VPC-SC dry run, data quality scans, audit queries |
| 5. Capstone | 11–12 | [`phase-5-capstone`](phase-5-capstone) | Config-driven legacy-to-BigQuery migration framework with reconciliation; PL/SQL translation; 30 practice exam questions |

## Getting started

1. A Google Cloud account with the free trial credit or a billing account. Most labs stay inside BigQuery's free tier (1 TiB of queries and 10 GiB of storage per month).
2. Use **Cloud Shell** for the labs (it has `gcloud`, `bq` and `terraform`), or install the Google Cloud SDK, Terraform ≥ 1.6 and Python ≥ 3.10 locally.
3. Start at [`phase-1-foundations/LAB.md`](phase-1-foundations/LAB.md). Later phases reuse the project, datasets and service account it creates.

## Cost guardrails

- Phase 1 creates a budget alert (set `billing_account` in `terraform.tfvars`).
- Streaming Dataflow jobs and Airflow environments bill while they run: drain or delete them at the end of each session (Phase 3 LAB says when).
- Clean up at the end: `phase-4-governance/terraform` → `terraform destroy`, then `phase-1-foundations/scripts/teardown.sh --project`.

## What was tested where

Everything that can run without a cloud account was run while building this repo:

| Component | Check |
| --- | --- |
| Beam pipeline | 4 unit tests on the DirectRunner, including a TestStream late-data test; local batch run over 3,000 generated events |
| Migration framework | 16 tests (type mapping, generated SQL, config validation, local end-to-end, tampered-file detection) |
| Airflow DAG | Imports cleanly on Airflow 3.1.8 with the Google and Beam providers; templates render |
| Dataform project | Compiles with `@dataform/cli` 3.2.0 (2 datasets, 5 assertions) |
| BigQuery SQL | Parsed with sqlglot (BigQuery dialect); scripting blocks reviewed by hand |
| Terraform | HCL syntax parsed; resource arguments checked against the provider docs. Not applied here: run `terraform plan` first |
| gcloud / bq commands | Flags checked against Cloud SDK 570 help |

Run the local tests yourself:

```bash
pip install "apache-beam>=2.70" pytest pyarrow sqlalchemy pyyaml google-cloud-bigquery
(cd phase-3-pipelines/dataflow && python -m pytest -q tests/)
(cd phase-5-capstone/framework && python -m pytest -q tests/)
```

## Product names

Google renamed several products in 2025–2026; job postings and the exam may use either name.

| Current name | Older name |
| --- | --- |
| Managed Service for Apache Airflow | Cloud Composer |
| Managed Service for Apache Spark | Dataproc, Serverless for Apache Spark |
| Knowledge Catalog | Dataplex Universal Catalog, Dataplex |
| Google Skills | Google Cloud Skills Boost |
| Sensitive Data Protection | Cloud DLP |

Data Catalog began a phased shutdown on June 1, 2026; BigQuery policy tags still use Data Catalog taxonomies.

## Repository layout

```
phase-1-foundations/   NOTES, LAB, terraform/, scripts/
phase-2-bigquery/      NOTES, LAB, sql/01..07, dataform/
phase-3-pipelines/     NOTES, LAB, dataflow/ (pipeline + tests + Flex Template), pubsub/, spark/,
                       airflow/dags/, cloudbuild/, setup_iam.sh, create_pipeline_tables.sql
phase-4-governance/    NOTES, LAB, terraform/, sql/, scripts/
phase-5-capstone/      NOTES, LAB, framework/ (migrate package + tests + config), translation/, exam/
```
