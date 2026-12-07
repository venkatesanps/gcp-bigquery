# Phase 2 lab — BigQuery from table design to cost control

**Time:** about 12 hours across 3 weeks · **Cost:** within the free tier (≈0.5 GB stored, a few GB scanned)

Uses the `dev_raw` and `dev_curated` datasets from Phase 1. Run SQL in the BigQuery console (Studio) or with `bq query --use_legacy_sql=false < file.sql`. In the console, select one statement and press Run to run it alone.

| Lab | File | What you learn | Time |
| --- | --- | --- | --- |
| 2.1 | `sql/01_generate_transactions.sql` | Generate 5M rows; partitioned + clustered table | 30 min |
| 2.2 | `sql/02_partition_pruning.sql` | Bytes billed with and without pruning | 1.5 h |
| 2.3 | `sql/03_nested_repeated.sql` | STRUCT, ARRAY, UNNEST, QUALIFY, windows, JSON | 2 h |
| 2.4 | `sql/04_merge_refiner.sql` | Incremental MERGE with partition pruning; SCD Type 2 | 2 h |
| 2.5 | `sql/05_cost_audit.sql` | INFORMATION_SCHEMA.JOBS cost audit; storage billing | 1 h |
| 2.6 | `sql/06_performance_and_recovery.sql` | Materialized views, time travel, snapshots, clones | 1.5 h |
| 2.7 | `sql/07_procedures.sql` | Procedures, transactions, error handling (PL/SQL equivalent) | 1.5 h |
| 2.8 | `dataform/` | Your refiner script as a Dataform incremental model with assertions | 2 h |

## Lab 2.2 — record your numbers

Fill this in as you go. The point is to see the gap yourself, not to read about it.

| Query | Estimate (dry run) | Bytes billed | Notes |
| --- | --- | --- | --- |
| Q1 flat table, 1 day + category | | | |
| Q2 partitioned + clustered | | | |
| Q5 `SELECT *` one day | | | |
| Q5 two columns one day | | | |
| Q6 filter on card_id | | | |
| Q6 filter on merchant_category | | | |

Dry run from the CLI:

```bash
bq query --use_legacy_sql=false --dry_run \
  "SELECT COUNT(*) FROM dev_curated.card_txn WHERE DATE(txn_ts) = '2026-03-15'"
```

Questions to answer in your notes:
1. Why is Q2's bytes billed lower than its estimate?
2. What error did Q3 and Q4 give, and how would you explain `require_partition_filter` to an analyst?
3. Which cluster column order would you choose if most queries filter by card?

## Lab 2.4 — MERGE pruning experiment

Run the MERGE in Part A twice on fresh copies of the delta: once as written, once with the line `AND DATE(T.txn_ts) IN UNNEST(delta_dates)` removed. Compare bytes billed in Job information. That one line is the difference between a cheap daily load and a full-table rewrite scan — a standard interview question.

## Lab 2.8 — Dataform

1. BigQuery console → **Dataform** → Create repository (name `card-refiner`, region `us-central1` or matching your data).
2. Create a development workspace. Replace the default files with the contents of `phase-2-bigquery/dataform/` (or connect the repository to this GitHub repo under Settings → Git).
3. In `workflow_settings.yaml`, set `defaultProject` to your project ID.
4. Grant the Dataform service agent `BigQuery Data Editor` on `dev_curated` and `BigQuery Job User` on the project (the console prompts you).
5. **Compile** — check the graph shows `card_txn_flat → stg_card_txn → fct_daily_category` with the assertions.
6. **Start execution → All actions.** The first run builds full tables.
7. Run lab 2.4 Part A again to add new raw rows (or insert a few rows into `dev_raw.card_txn_flat`), then rerun only `stg_card_txn`. Check in the compiled SQL that the incremental run is a MERGE limited by `updatePartitionFilter`.
8. Break an assertion on purpose: `UPDATE dev_raw.card_txn_flat SET amount_usd = -1 WHERE txn_id = 'T0000000001'`, run again, and read the failure.

Local check without GCP (optional): `npm i -g @dataform/cli@3.2.0`, then `dataform compile` inside the `dataform/` folder.

## Translate one of your own scripts (the most valuable hour of this phase)

Pick one real Snowflake refiner script you know well (do not copy proprietary code; rewrite it from memory with made-up names). Translate it to BigQuery and note every change you had to make: functions, MERGE syntax, VARIANT handling, clustering, task scheduling. That list becomes your interview story for "how would you migrate Snowflake workloads to BigQuery?"

## Done when

- [ ] You can predict, before running, roughly what a query against `card_txn` will bill
- [ ] Your Lab 2.2 table is filled in
- [ ] SCD2 check in lab 2.4 B4 returns zero rows
- [ ] The cost audit shows your top queries and you fixed at least one
- [ ] The Dataform run is green, and you have seen an assertion fail
- [ ] One Snowflake script translated, with a list of differences

## Optional: on Google Skills

- "Modernizing Data Lakes and Data Warehouses with Google Cloud" (≈8 h)
- "Boost Productivity with Gemini in BigQuery" (≈4 h)
