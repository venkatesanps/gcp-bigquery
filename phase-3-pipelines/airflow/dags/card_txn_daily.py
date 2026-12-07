"""Daily card transaction batch: GCS file -> Dataflow -> BigQuery MERGE -> checks -> Spark summary.

Works on Managed Service for Apache Airflow (Cloud Composer) and on a local
Airflow 2.10+/3.x with apache-airflow-providers-google installed.

Settings come from environment variables (set them in the Composer environment
or your shell before `airflow standalone`):
  LAB_PROJECT      your project ID            (required)
  LAB_REGION       default us-central1
  LAB_BUCKET       default <project>-dev-raw
  LAB_SA           default pipeline-dev@<project>.iam.gserviceaccount.com

Flow for each logical date {{ ds }}:
  wait_for_file          GCS sensor on landing/card_txn/{{ ds }}/_SUCCESS (deferrable)
  dataflow_batch         Flex Template, batch mode: files -> dev_raw.card_txn_batch (+ dead letters)
  merge_to_curated       idempotent MERGE into dev_curated.card_txn for that day only
  check_rows_landed      fail if the day has zero rows
  check_dead_letter_rate fail if more than 5% of the day's records were rejected
  clear_summary_day      delete the day's summary partition (makes the Spark step re-runnable)
  spark_summary          serverless Spark batch -> dev_curated.merchant_daily_summary
  reconcile_summary      summary total must equal curated total for the day
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

try:  # Airflow 3
    from airflow.sdk import DAG
except ImportError:  # Airflow 2.x
    from airflow import DAG

from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryCheckOperator,
    BigQueryInsertJobOperator,
)
from airflow.providers.google.cloud.operators.dataflow import DataflowStartFlexTemplateOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator
from airflow.providers.google.cloud.sensors.gcs import GCSObjectExistenceSensor

PROJECT = os.environ.get("LAB_PROJECT", "your-project-id")
REGION = os.environ.get("LAB_REGION", "us-central1")
BUCKET = os.environ.get("LAB_BUCKET", f"{PROJECT}-dev-raw")
SA = os.environ.get("LAB_SA", f"pipeline-dev@{PROJECT}.iam.gserviceaccount.com")
LOCATION = "US"  # BigQuery dataset location

TEMPLATE = f"gs://{BUCKET}/templates/card_txn_pipeline.json"
SPARK_FILE = f"gs://{BUCKET}/code/daily_merchant_summary.py"

MERGE_SQL = """
MERGE `{project}.dev_curated.card_txn` AS T
USING (
  SELECT *
  FROM `{project}.dev_raw.card_txn_batch`
  WHERE DATE(event_ts) = '{{{{ ds }}}}'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY txn_id ORDER BY ingest_ts DESC) = 1
) AS S
ON T.txn_id = S.txn_id
AND DATE(T.txn_ts) = '{{{{ ds }}}}'
WHEN MATCHED AND (T.status != S.status OR T.amount_usd != S.amount_usd) THEN
  UPDATE SET status = S.status, amount_usd = S.amount_usd, loaded_at = S.ingest_ts
WHEN NOT MATCHED THEN
  INSERT (txn_id, card_id, merchant_id, merchant_category, state, amount_usd,
          txn_ts, status, is_fraud, loaded_at)
  VALUES (S.txn_id, S.card_id, S.merchant_id, S.merchant_category, S.state, S.amount_usd,
          S.event_ts, S.status, FALSE, S.ingest_ts)
""".format(project=PROJECT)

default_args = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="card_txn_daily",
    description="GCS -> Dataflow -> BigQuery MERGE -> checks -> Spark summary",
    start_date=datetime(2026, 3, 1),
    schedule="0 6 * * *",          # 06:00 UTC daily
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["gcp-learning-path", "phase-3"],
) as dag:

    wait_for_file = GCSObjectExistenceSensor(
        task_id="wait_for_file",
        bucket=BUCKET,
        object="landing/card_txn/{{ ds }}/_SUCCESS",
        deferrable=True,             # frees the worker slot while waiting
        timeout=6 * 60 * 60,
    )

    dataflow_batch = DataflowStartFlexTemplateOperator(
        task_id="dataflow_batch",
        project_id=PROJECT,
        location=REGION,
        wait_until_finished=True,
        body={
            "launchParameter": {
                "jobName": "card-txn-batch-{{ ds_nodash }}",
                "containerSpecGcsPath": TEMPLATE,
                "parameters": {
                    "mode": "batch",
                    "input_files": f"gs://{BUCKET}/landing/card_txn/{{{{ ds }}}}/*.jsonl",
                    "output_table": f"{PROJECT}:dev_raw.card_txn_batch",
                    "agg_table": f"{PROJECT}:dev_curated.card_txn_5min_batch",
                    "dead_letter_table": f"{PROJECT}:dev_raw.card_txn_dead_letter",
                },
                "environment": {
                    "serviceAccountEmail": SA,
                    "tempLocation": f"gs://{BUCKET}/tmp",
                    "ipConfiguration": "WORKER_IP_PRIVATE",
                    "maxWorkers": 2,
                },
            }
        },
    )

    merge_to_curated = BigQueryInsertJobOperator(
        task_id="merge_to_curated",
        project_id=PROJECT,
        location=LOCATION,
        configuration={"query": {"query": MERGE_SQL, "useLegacySql": False}},
    )

    check_rows_landed = BigQueryCheckOperator(
        task_id="check_rows_landed",
        location=LOCATION,
        use_legacy_sql=False,
        sql=f"SELECT COUNT(*) > 0 FROM `{PROJECT}.dev_curated.card_txn` WHERE DATE(txn_ts) = '{{{{ ds }}}}'",
    )

    check_dead_letter_rate = BigQueryCheckOperator(
        task_id="check_dead_letter_rate",
        location=LOCATION,
        use_legacy_sql=False,
        sql=f"""
        SELECT
          SAFE_DIVIDE(
            (SELECT COUNT(*) FROM `{PROJECT}.dev_raw.card_txn_dead_letter`
              WHERE received_at >= TIMESTAMP('{{{{ dag_run.start_date }}}}')),
            (SELECT COUNT(*) FROM `{PROJECT}.dev_raw.card_txn_batch`
              WHERE DATE(event_ts) = '{{{{ ds }}}}')
          ) <= 0.05
        """,
    )

    clear_summary_day = BigQueryInsertJobOperator(
        task_id="clear_summary_day",
        project_id=PROJECT,
        location=LOCATION,
        configuration={
            "query": {
                "query": f"""
                CREATE TABLE IF NOT EXISTS `{PROJECT}.dev_curated.merchant_daily_summary` (
                  merchant_id STRING, merchant_category STRING, txns INT64, total_usd FLOAT64,
                  p95_amount_usd FLOAT64, declined_txns INT64, fraud_txns INT64, run_date DATE)
                PARTITION BY run_date CLUSTER BY merchant_category;
                DELETE FROM `{PROJECT}.dev_curated.merchant_daily_summary`
                WHERE run_date = '{{{{ ds }}}}';
                """,
                "useLegacySql": False,
            }
        },
    )

    spark_summary = DataprocCreateBatchOperator(
        task_id="spark_summary",
        project_id=PROJECT,
        region=REGION,
        batch_id="merchant-summary-{{ ds_nodash }}-{{ macros.datetime.utcnow().strftime('%H%M%S') }}",
        batch={
            "pyspark_batch": {
                "main_python_file_uri": SPARK_FILE,
                "args": [f"--project={PROJECT}", "--run_date={{ ds }}"],
            },
            "environment_config": {"execution_config": {"service_account": SA}},
        },
    )

    reconcile_summary = BigQueryCheckOperator(
        task_id="reconcile_summary",
        location=LOCATION,
        use_legacy_sql=False,
        sql=f"""
        SELECT ABS(
          (SELECT IFNULL(SUM(total_usd), 0) FROM `{PROJECT}.dev_curated.merchant_daily_summary`
            WHERE run_date = '{{{{ ds }}}}')
          -
          (SELECT IFNULL(ROUND(SUM(amount_usd), 2), 0) FROM `{PROJECT}.dev_curated.card_txn`
            WHERE DATE(txn_ts) = '{{{{ ds }}}}')
        ) < 1.0
        """,
    )

    (
        wait_for_file
        >> dataflow_batch
        >> merge_to_curated
        >> [check_rows_landed, check_dead_letter_rate]
        >> clear_summary_day
        >> spark_summary
        >> reconcile_summary
    )
