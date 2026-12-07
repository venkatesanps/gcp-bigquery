#!/usr/bin/env bash
# Create the Pub/Sub topic, a dead-letter topic, and two subscriptions:
#   card-txn-dataflow  -> pulled by the Dataflow streaming job
#   card-txn-to-bq     -> BigQuery subscription: writes messages straight to a table, no code
set -euo pipefail

PROJECT="$(gcloud config get-value project 2>/dev/null)"
PROJECT_NUMBER="$(gcloud projects describe "${PROJECT}" --format='value(projectNumber)')"
PUBSUB_SA="service-${PROJECT_NUMBER}@gcp-sa-pubsub.iam.gserviceaccount.com"

echo ">> Topics"
gcloud pubsub topics create card-txn
gcloud pubsub topics create card-txn-dlq

echo ">> Pull subscription for Dataflow, with a dead-letter policy"
gcloud pubsub subscriptions create card-txn-dataflow \
  --topic=card-txn \
  --ack-deadline=60 \
  --message-retention-duration=1d \
  --dead-letter-topic=card-txn-dlq \
  --max-delivery-attempts=5
gcloud pubsub subscriptions create card-txn-dlq-sub --topic=card-txn-dlq

# Pub/Sub's service agent must be able to publish to the DLQ and ack the source.
gcloud pubsub topics add-iam-policy-binding card-txn-dlq \
  --member="serviceAccount:${PUBSUB_SA}" --role=roles/pubsub.publisher
gcloud pubsub subscriptions add-iam-policy-binding card-txn-dataflow \
  --member="serviceAccount:${PUBSUB_SA}" --role=roles/pubsub.subscriber

echo ">> BigQuery subscription (raw messages land in a table with no pipeline)"
bq query --use_legacy_sql=false "
CREATE TABLE IF NOT EXISTS dev_raw.card_txn_pubsub_raw (
  subscription_name STRING,
  message_id        STRING,
  publish_time      TIMESTAMP,
  data              STRING,
  attributes        STRING
)
PARTITION BY DATE(publish_time)"
bq add-iam-policy-binding --member="serviceAccount:${PUBSUB_SA}" \
  --role=roles/bigquery.dataEditor "${PROJECT}:dev_raw.card_txn_pubsub_raw"

gcloud pubsub subscriptions create card-txn-to-bq \
  --topic=card-txn \
  --bigquery-table="${PROJECT}:dev_raw.card_txn_pubsub_raw" \
  --write-metadata

echo ">> Let the pipeline SA read the Dataflow subscription"
gcloud pubsub subscriptions add-iam-policy-binding card-txn-dataflow \
  --member="serviceAccount:pipeline-dev@${PROJECT}.iam.gserviceaccount.com" --role=roles/pubsub.subscriber

echo "Done. Each subscription gets its own copy of every message (fan-out)."
