"""Daily merchant summary with PySpark on Managed Service for Apache Spark (Dataproc).

Reads one day of dev_curated.card_txn through the Spark BigQuery connector
(the date filter is pushed down, so only that partition is read), aggregates per
merchant, and appends to dev_curated.merchant_daily_summary.

The job APPENDS. Re-running a day without deleting it first would double it, so
the Airflow DAG deletes the day's partition before calling this job (idempotency
lives in orchestration).

Submit as a serverless batch:
  gcloud dataproc batches submit pyspark daily_merchant_summary.py \
    --region=us-central1 \
    --service-account=pipeline-dev@$PROJECT.iam.gserviceaccount.com \
    -- --project=$PROJECT --run_date=2026-03-15
"""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--project", required=True)
    parser.add_argument("--run_date", required=True, help="YYYY-MM-DD")
    parser.add_argument("--source_table", default="dev_curated.card_txn")
    parser.add_argument("--target_table", default="dev_curated.merchant_daily_summary")
    args = parser.parse_args()

    spark = SparkSession.builder.appName(f"merchant-summary-{args.run_date}").getOrCreate()

    txns = (
        spark.read.format("bigquery")
        .option("table", f"{args.project}.{args.source_table}")
        # Pushed down to BigQuery: prunes to one partition and satisfies require_partition_filter.
        .option("filter", f"DATE(txn_ts) = '{args.run_date}'")
        .load()
        .select("merchant_id", "merchant_category", "amount_usd", "status", "is_fraud")
    )

    summary = (
        txns.groupBy("merchant_id", "merchant_category")
        .agg(
            F.count(F.lit(1)).alias("txns"),
            F.round(F.sum("amount_usd"), 2).alias("total_usd"),
            F.round(F.expr("percentile_approx(amount_usd, 0.95)"), 2).alias("p95_amount_usd"),
            F.sum(F.when(F.col("status") == "DECLINED", 1).otherwise(0)).alias("declined_txns"),
            F.sum(F.when(F.col("is_fraud"), 1).otherwise(0)).alias("fraud_txns"),
        )
        .withColumn("run_date", F.to_date(F.lit(args.run_date)))
    )

    (
        summary.write.format("bigquery")
        .option("table", f"{args.project}.{args.target_table}")
        .option("writeMethod", "direct")          # Storage Write API, no temp GCS bucket
        .option("partitionField", "run_date")     # used when the connector creates the table
        .option("partitionType", "DAY")
        .option("clusteredFields", "merchant_category")
        .mode("append")
        .save()
    )

    print(f"wrote {summary.count()} merchant rows for {args.run_date}")
    spark.stop()


if __name__ == "__main__":
    main()
