# Phase 3 lab — streaming and batch pipelines, orchestrated and deployed

**Time:** about 14 hours across 3 weeks · **Cost:** a few dollars if you stop streaming jobs and delete the Airflow environment the same day

| Lab | Folder | What you build | Time |
| --- | --- | --- | --- |
| 3.0 | `setup_iam.sh`, `create_pipeline_tables.sql` | Roles, networking and tables | 30 min |
| 3.1 | `dataflow/` (local) | Beam pipeline + unit tests on your laptop, no GCP | 3 h |
| 3.2 | `pubsub/` | Topics, subscriptions, DLQ, BigQuery subscription, publisher | 1.5 h |
| 3.3 | `dataflow/` (cloud) | Streaming job on Dataflow with late data and dead letters | 2.5 h |
| 3.4 | `spark/` | Serverless Spark batch reading and writing BigQuery | 1.5 h |
| 3.5 | `airflow/` | DAG: sensor → Dataflow → MERGE → checks → Spark → reconcile | 3 h |
| 3.6 | `cloudbuild/` | CI/CD: tests gate the Flex Template build and DAG deploy | 2 h |

> **Cost rules for this phase.** A streaming Dataflow job bills for its workers every minute it runs: drain it at the end of each session. An Airflow environment bills continuously while it exists: do most DAG work on local Airflow (lab 3.5) and create the managed environment only for one session, then delete it.

## 3.0 Setup

```bash
cd phase-3-pipelines
./setup_iam.sh
bq query --use_legacy_sql=false < create_pipeline_tables.sql
```

Note: the pipeline account can now write to `dev_raw`, so Phase 1's probe test 2 will report FAIL from here on. That is expected — the pipeline lands raw data now. Ask yourself whether you would rather use a separate landing dataset to keep `dev_raw` read-only (a good design discussion).

## 3.1 Beam locally (no cloud)

```bash
cd dataflow
python -m venv .venv && source .venv/bin/activate
pip install "apache-beam>=2.70" pytest
python -m pytest -q tests/            # 4 tests pass

python ../pubsub/publisher.py file --out /tmp/sample.jsonl --count 3000
python card_txn_pipeline.py --mode batch --input_files /tmp/sample.jsonl --dry_run 2>&1 | grep -c DEAD
```

Exercises:
1. Read `test_late_data_updates_then_gets_dropped`. Predict the output, then change `allowed_lateness_seconds` to 0 and predict again. Run it.
2. Change `AccumulationMode.ACCUMULATING` to `DISCARDING`. What does the LATE pane contain now? Update the test.
3. Add a sliding window transform (`window.SlidingWindows(600, 60)`) and a test for it.
4. Add a side input: a small dict of blocked merchants; route their transactions to a third tagged output.

## 3.2 Pub/Sub

```bash
cd ../pubsub
./setup_pubsub.sh
pip install google-cloud-pubsub
python publisher.py pubsub --project "$(gcloud config get-value project)" --topic card-txn --rate 10 --duration 60
```

Then:
- Query `dev_raw.card_txn_pubsub_raw`: the BigQuery subscription landed messages with no pipeline at all.
- `gcloud pubsub subscriptions pull card-txn-dataflow --limit=3 --auto-ack` — look at the `event_ts_ms` attribute.
- Seek back: `gcloud pubsub subscriptions seek card-txn-dataflow --time=$(date -u -d '-10 min' +%Y-%m-%dT%H:%M:%SZ)`.

## 3.3 Streaming on Dataflow

```bash
cd ../dataflow
PROJECT=$(gcloud config get-value project); BUCKET=${PROJECT}-dev-raw
pip install "apache-beam[gcp]>=2.70"
python card_txn_pipeline.py --mode streaming \
  --input_subscription projects/$PROJECT/subscriptions/card-txn-dataflow \
  --output_table $PROJECT:dev_raw.card_txn_stream \
  --agg_table $PROJECT:dev_curated.card_txn_5min \
  --dead_letter_table $PROJECT:dev_raw.card_txn_dead_letter \
  --runner DataflowRunner --project $PROJECT --region us-central1 \
  --temp_location gs://$BUCKET/tmp --staging_location gs://$BUCKET/staging \
  --service_account_email pipeline-dev@$PROJECT.iam.gserviceaccount.com \
  --no_use_public_ips --enable_streaming_engine --max_num_workers 2 \
  --job_name card-txn-stream
```

In a second terminal, publish for 15 minutes with 10% late events:

```bash
python ../pubsub/publisher.py pubsub --project $PROJECT --rate 20 --duration 900 --late-pct 0.10 --bad-pct 0.02
```

While it runs:
- Open the job graph in the console. Find **data freshness**, **system lag**, and the throughput of each step.
- After about 10 minutes, query `dev_curated.card_txn_5min` for one category ordered by `window_start, pane_index`. Find a window with an ON_TIME and a LATE row. Compare with `v_card_txn_5min_latest`.
- Query `dev_raw.card_txn_dead_letter` and group by `error`.

**Stop it:** `gcloud dataflow jobs drain $(gcloud dataflow jobs list --status=active --filter="name=card-txn-stream" --format="value(id)") --region us-central1`

## 3.4 Serverless Spark

```bash
cd ../spark
gcloud dataproc batches submit pyspark daily_merchant_summary.py \
  --region=us-central1 \
  --service-account=pipeline-dev@$PROJECT.iam.gserviceaccount.com \
  -- --project=$PROJECT --run_date=2026-03-15
```

Check `dev_curated.merchant_daily_summary`. Run it a second time and count rows: they double. That is why the DAG deletes the partition first. Fix it a second way: change the job to write to a staging table and MERGE.

## 3.5 Airflow

### Local Airflow first (free)

```bash
python -m venv ~/af && source ~/af/bin/activate
pip install "apache-airflow>=3.1,<3.2" apache-airflow-providers-google apache-airflow-providers-apache-beam
export AIRFLOW_HOME=~/airflow LAB_PROJECT=$PROJECT
mkdir -p $AIRFLOW_HOME/dags && cp ../airflow/dags/card_txn_daily.py $AIRFLOW_HOME/dags/
gcloud auth application-default login
airflow standalone          # UI at http://localhost:8080, password printed in the output
```

The Dataflow operator imports need `apache-airflow-providers-apache-beam` even though you only launch a template — without it the DAG fails to import.

Build the template and publish the Spark file once (or let lab 3.6 do it):

```bash
gcloud builds submit --config=phase-3-pipelines/cloudbuild/cloudbuild.yaml --substitutions=_BUCKET=$BUCKET .   # from the repo root
```

Then drop a day of data and trigger the DAG for that date:

```bash
python phase-3-pipelines/pubsub/publisher.py file --out /tmp/part-000.jsonl --count 20000 --date 2026-04-01
gcloud storage cp /tmp/part-000.jsonl gs://$BUCKET/landing/card_txn/2026-04-01/part-000.jsonl
echo -n | gcloud storage cp - gs://$BUCKET/landing/card_txn/2026-04-01/_SUCCESS
airflow dags trigger card_txn_daily --logical-date 2026-04-01T06:00:00+00:00
```

Exercises:
1. Clear and rerun the whole DAG run for 2026-04-01. Confirm row counts did not change (idempotency).
2. Upload a file with `--bad-pct 0.2` for 2026-04-02. Which task fails, and what does the log say?
3. Add a task that sends the day's dead-letter count to the task log or an alert.

### Managed Airflow (one session only)

```bash
gcloud composer environments create card-lab --location us-central1 \
  --image-version composer-3-airflow-<AIRFLOW_VERSION> \
  --service-account pipeline-dev@$PROJECT.iam.gserviceaccount.com \
  --env-variables LAB_PROJECT=$PROJECT
```

Check `gcloud composer environments create --help` and the release notes for the current image versions first; image strings change often. Deploy the DAG (`gcloud composer environments storage dags import ...`), run it once, then **delete the environment** (`gcloud composer environments delete card-lab --location us-central1`).

## 3.6 Cloud Build

1. Cloud Build → Triggers → Connect repository → this GitHub repo.
2. Create a trigger on push to `main`, config `phase-3-pipelines/cloudbuild/cloudbuild.yaml`, substitutions `_BUCKET`, and optionally `_COMPOSER_ENV`.
3. Choose a service account with the roles listed at the top of the YAML.
4. Push a change that breaks a unit test. Confirm the build stops at `unit-tests` and nothing is deployed. Fix it and push again.

## Done when

- [ ] All four Beam tests pass and you added at least one of your own
- [ ] You saw an ON_TIME and a LATE pane for the same window in BigQuery and can explain them
- [ ] Dead letters land in their table with readable error messages
- [ ] The DAG runs green end to end, and rerunning a date changes nothing
- [ ] A push to GitHub runs tests and deploys the template without manual steps
- [ ] No streaming job or Airflow environment left running

## Optional: on Google Skills

- "Introduction to Data Engineering on Google Cloud" (≈9.5 h)
- The Dataflow and streaming courses in the Data Engineer Learning Path
