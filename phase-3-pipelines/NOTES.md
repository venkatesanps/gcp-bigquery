# Phase 3 — Pipelines and orchestration (weeks 6–8)

Goal: build batch and streaming pipelines into BigQuery and run them from Airflow with CI/CD. Dataflow/Beam is the genuinely new skill; give it most of weeks 6 and 7.

Product names: Cloud Composer is now **Managed Service for Apache Airflow**; Dataproc and Serverless for Apache Spark are now **Managed Service for Apache Spark**. The CLI commands (`gcloud composer`, `gcloud dataproc`) and most job postings still use the old names.

---

## 1. Pub/Sub

| Concept | Meaning | AWS analogue |
| --- | --- | --- |
| Topic | Named stream that publishers write to | SNS topic / Kinesis stream |
| Subscription | A cursor on a topic; **each subscription gets every message** | SQS queue subscribed to SNS |
| Pull / push / BigQuery / Cloud Storage subscription | How messages are delivered | Lambda trigger, Firehose |
| Ack deadline | Time to ack before redelivery | SQS visibility timeout |
| Dead-letter topic | Where messages go after N failed deliveries | SQS DLQ |
| Ordering key | Ordered delivery per key | Kinesis partition key / FIFO group |
| Exactly-once delivery | Per subscription option for pull | SQS FIFO |

- Delivery is **at-least-once** by default: design consumers to be idempotent (dedupe on a business key such as `txn_id`).
- Retention: unacked messages are kept up to 7 days by default (topic retention can be longer). **Seek** replays a subscription to a timestamp or snapshot — useful for reprocessing.
- **BigQuery subscriptions** write messages straight to a table with no code — good for raw landing; any transformation still needs Dataflow or SQL afterwards.

## 2. Apache Beam model (the part to really learn)

```
Pipeline
 └── PCollection  (a distributed dataset — bounded = batch, unbounded = streaming)
      └── PTransform  (ParDo/Map, GroupByKey, CombinePerKey, Flatten, Partition, composite transforms)
```

- **ParDo / DoFn:** per-element processing; can emit to several **tagged outputs** (how dead-letter routing is done).
- **GroupByKey / CombinePerKey:** the shuffle. Prefer `CombinePerKey` with a `CombineFn`: Beam combines on each worker before the shuffle, like a map-side combiner.
- **Side inputs:** small datasets broadcast to every worker (e.g. a merchant lookup).
- **Same code, batch and streaming:** a pipeline reads bounded (files) or unbounded (Pub/Sub) input; the transforms do not change.

### Event time, windows, watermarks, triggers
| Term | Meaning |
| --- | --- |
| Event time | When it happened (the transaction timestamp) |
| Processing time | When the pipeline sees it |
| Window | How elements are grouped in event time: **fixed** (5 min), **sliding** (10 min every 1 min), **session** (gap-based, per key), global |
| Watermark | The pipeline's estimate that "all data up to time T has arrived" |
| Trigger | When to emit a window's result: at the watermark (on time), early (speculative), late (when late data arrives) |
| Allowed lateness | How long after the watermark passes a window that late data is still accepted |
| Accumulation mode | **Accumulating** — each firing has the full updated total; **Discarding** — each firing has only the new data |

The lab's `test_late_data_updates_then_gets_dropped` shows all of this in 20 lines: an ON_TIME pane with 1 transaction, a LATE pane with the updated total of 2, and a too-late element dropped. **Run that test and read it until you can explain it without notes — it is the most likely Dataflow interview question.**

How downstream handles multiple panes: write every pane with `pane_index`, and read the latest per window (the `v_card_txn_5min_latest` view), or MERGE on the window key.

## 3. Dataflow (running Beam on GCP)

- **Runner:** `DataflowRunner`. Workers are Compute Engine VMs managed for you; autoscaling on by default.
- **Streaming Engine:** moves shuffle and state off the workers into the service — smoother autoscaling, smaller workers. **Dataflow Prime** adds vertical autoscaling and right-fitting.
- **Flex Templates:** package a pipeline as a container image plus a JSON spec in GCS, so anyone (Airflow, a scheduler, the console) launches it with parameters and no local SDK. This is how production pipelines are deployed.
- **Exactly-once:** Dataflow streaming processes each record exactly once internally; sinks still need idempotent writes (BigQuery Storage Write API with exactly-once streams, or dedupe keys).
- **Security settings banks use:** `--no_use_public_ips` (`WORKER_IP_PRIVATE`), a dedicated worker service account, CMEK (`--dataflow_kms_key`), a specific subnetwork.
- **Operations:** drain (finish in-flight data, then stop) vs cancel (stop now). Update a running streaming job in place with `--update` and a transform name mapping. Watch **system lag**, **data freshness** and **backlog** in the job metrics.
- **Hot keys:** one key with most of the data makes one worker the bottleneck. Fixes: add a random sub-key and combine twice, or `CombinePerKey(...).with_hot_key_fanout(n)`.

### Writing to BigQuery from Beam
| Method | Use |
| --- | --- |
| `FILE_LOADS` | Batch; free load jobs; also usable in streaming with a triggering frequency |
| `STREAMING_INSERTS` | Simple streaming; per-GB cost; at-least-once |
| `STORAGE_WRITE_API` | Recommended for new pipelines: cheaper than streaming inserts, exactly-once option. In Python it is a cross-language transform (needs a Java expansion service), which is why the lab uses the other two |

## 4. Spark on GCP (Managed Service for Apache Spark / Dataproc)

| Option | When |
| --- | --- |
| Serverless batches (`gcloud dataproc batches submit pyspark`) | Default for jobs: no cluster to size or delete |
| Clusters on Compute Engine | Long-lived interactive work, custom images, special tuning; use ephemeral clusters per job when possible |
| Spark BigQuery connector | Read with filter push-down and the Storage Read API; write with the Storage Write API (`writeMethod=direct`) |

**Beam/Dataflow or Spark?** Rewrite in Beam for streaming and new pipelines that want serverless autoscaling. Keep Spark for existing Spark code (lift and shift), heavy ML/feature engineering libraries, or teams with Spark skills. Interviewers want the trade-off, not a winner.

## 5. Orchestration: Airflow on GCP

- Managed Airflow environment: scheduler, web server, workers and a GCS bucket whose `dags/` folder holds your DAGs. Recent versions run Airflow 3.
- **Google provider operators** you will use most: `BigQueryInsertJobOperator`, `BigQueryCheckOperator`, `GCSObjectExistenceSensor`, `DataflowStartFlexTemplateOperator`, `DataprocCreateBatchOperator`, `GCSToBigQueryOperator`.
- **Deferrable operators/sensors** (`deferrable=True`): release the worker slot while waiting — use them for sensors and long-running jobs.
- Idempotency: every task must be safe to rerun for the same `{{ ds }}`. Patterns: MERGE instead of INSERT, delete-then-insert for a partition, deterministic job names.
- Keep DAG files light: no heavy imports or API calls at parse time; config from environment variables or Airflow Variables read inside templates.
- Alternatives for simple cases: BigQuery scheduled queries, Dataform workflow configurations, Workflows + Cloud Scheduler.

## 6. CI/CD for data pipelines

- **Cloud Build:** YAML steps run in containers; triggers on Git push or PR. Lab file: `cloudbuild/cloudbuild.yaml` (test → build Flex Template → publish Spark file → deploy DAG).
- **Artifact Registry:** container images (Flex Template images) and Python packages.
- **Promotion:** the same artifact moves dev → prod with environment-specific substitutions; prod deploys need approval (Cloud Build approvals or a protected branch).
- **Terraform** for infrastructure (datasets, topics, IAM, Composer environment), pipeline code through Cloud Build.

## 7. Observability

- **Cloud Logging:** Dataflow worker logs, Airflow task logs, BigQuery audit logs. Create **log-based metrics** for error patterns.
- **Cloud Monitoring:** Dataflow system lag and data freshness, Pub/Sub `oldest_unacked_message_age` and backlog, Composer DAG run failures. Alerting policies to email, Slack or PagerDuty.
- **Data SLAs:** "card_txn for day D is complete by 07:00" → a check task plus an alert on its failure.

## Self-check

1. A streaming dashboard shows a 5-minute window total, then the number changes 8 minutes later. Explain why, and how you would design the table so consumers are not confused.
2. Your Dataflow job's system lag grows all day while CPU is low on most workers. What do you suspect and how do you fix it?
3. When would you choose a Pub/Sub BigQuery subscription over Dataflow?
4. How do you make the Airflow DAG safe to rerun for a past date?
5. Why use `CombinePerKey` with a `CombineFn` instead of `GroupByKey` then sum?
6. Drain vs cancel: which one before deploying a breaking change to a streaming job, and why?

<details><summary>Answers</summary>

1. Late data inside allowed lateness fired a LATE pane with an accumulated total. Store `pane_index`/`pane_timing`, expose a "latest pane" view, or MERGE on the window key.
2. A hot key (one worker doing most of the work). Fan out the key (`with_hot_key_fanout`), add a sub-key, or pre-aggregate; check the job's hot-key logging.
3. When you only need raw landing with no transformation, enrichment or windowing.
4. Every task idempotent for `{{ ds }}`: MERGE keyed on `txn_id` limited to that day, delete-then-write the summary partition, dedupe staging rows with QUALIFY.
5. Partial combining on each worker before the shuffle moves far less data; GroupByKey ships every element.
6. Drain finishes buffered windows, so no data is lost; then launch the new job. Cancel drops in-flight data.
</details>
