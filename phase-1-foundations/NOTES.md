# Phase 1 — GCP foundations (weeks 1–2)

Goal: explain and build the GCP resource and IAM model as fluently as you do AWS.

---

## 1. Resource hierarchy

```
Organization (example.com)          <- needs Cloud Identity / Workspace domain
 └── Folder (e.g. "data-platform")   <- optional, nestable
      └── Folder ("dev" / "prod")
           └── Project               <- the unit of billing, quota, API enablement, IAM
                └── Resources        <- buckets, BigQuery datasets, Pub/Sub topics ...
```

| Concept | AWS mental model | What is different in GCP |
| --- | --- | --- |
| Organization | AWS Organization root | Tied to a domain. A personal Gmail account has **no** organization, so no folders, Org Policy or VPC Service Controls. |
| Folder | Organizational Unit (OU) | IAM policies set on a folder are **inherited** by every project under it. |
| Project | AWS account | Lightweight: create and delete them freely. Has a globally unique **project ID** (immutable), a display name, and a **project number**. |
| Labels | Tags | Key/value on resources; flow into billing export for cost allocation. |
| Billing account | Payer account | One billing account can pay for many projects. Budgets and alerts live here. |

Key rule: **IAM is additive and inherited.** A role granted at the org or folder flows down; you cannot "deny" lower down with a normal allow policy (IAM Deny policies exist separately and are rarely used in labs).

## 2. IAM

A policy is a set of **bindings**: `role -> [members]`, attached to a resource.

- **Principals (members):** `user:`, `group:`, `serviceAccount:`, `domain:`, `principalSet://` (workload identity), `allUsers` (never in a bank).
- **Role types:**
  - *Basic* — Owner / Editor / Viewer. Too broad; avoid outside personal sandboxes.
  - *Predefined* — e.g. `roles/bigquery.dataViewer`, `roles/bigquery.jobUser`, `roles/storage.objectAdmin`. Use these.
  - *Custom* — your own permission list, at org or project level.
- **Where to bind:** org, folder, project, or the resource itself (a BigQuery dataset, table, bucket, Pub/Sub topic). Bind as low as possible.

### BigQuery's two-part permission model (common interview question)
To run a query you need **both**:
1. permission to **run a job** in a project — `roles/bigquery.jobUser` (on the project that pays), and
2. permission to **read the data** — `roles/bigquery.dataViewer` on the dataset/table.

The project that runs the job is the one billed, even when the data lives in another project. This is how GCP separates "compute project" from "storage project" — the equivalent of a Snowflake warehouse owned by one account reading shared data.

### Service accounts
- Identity for workloads. Email looks like `name@PROJECT_ID.iam.gserviceaccount.com`.
- **Avoid downloaded JSON keys.** Prefer:
  - attaching the SA to the resource (Dataflow job, Composer environment, VM, Cloud Run),
  - **impersonation** (`--impersonate-service-account`) for humans testing as the SA,
  - **Workload Identity Federation** for external systems (GitHub Actions, AWS, on-prem) — the GCP version of IAM Roles Anywhere / OIDC trust.
- `roles/iam.serviceAccountTokenCreator` lets a user impersonate an SA; `roles/iam.serviceAccountUser` lets a user attach an SA to a resource.

## 3. Cloud Storage (GCS)

| Class | Min storage duration | Use |
| --- | --- | --- |
| Standard | none | Landing zone, hot data |
| Nearline | 30 days | Monthly access |
| Coldline | 90 days | Quarterly access |
| Archive | 365 days | Regulatory retention |

- **Location types:** region (`us-central1`), dual-region, multi-region (`US`). BigQuery datasets and the buckets you load from should be in compatible locations.
- **Uniform bucket-level access** — IAM only, no per-object ACLs. Turn it on.
- **Public access prevention** — `enforced` blocks any public grant.
- **Lifecycle rules** — move to colder classes or delete by age; the S3 lifecycle equivalent.
- **Object versioning, retention policies and bucket lock** — WORM retention for records (think SEC 17a-4 style requirements).
- **Signed URLs** — time-limited access, like S3 presigned URLs.

## 4. Networking you need as a data engineer

- **VPC** is global in GCP; subnets are regional (in AWS both VPC and subnets are regional).
- **Private Google Access** — VMs and Dataflow workers without external IPs can still reach Google APIs (BigQuery, GCS). Banks run Dataflow with `--no_use_public_ips`.
- **Private Service Connect** — private endpoints to Google APIs or managed services; similar to AWS PrivateLink / VPC endpoints.
- **Firewall rules** are VPC-level and use network tags or service accounts as targets.
- **VPC Service Controls** (Phase 4) — a perimeter around projects that stops data from being copied out, even by a user who has IAM access.

## 5. Tooling

| Tool | Use |
| --- | --- |
| `gcloud` | Everything: projects, IAM, Dataflow, Dataproc/Spark, Pub/Sub, Composer |
| `bq` | BigQuery: `bq query`, `bq load`, `bq mk`, `bq show --schema` |
| `gcloud storage` | GCS (replaces most `gsutil` use) |
| Cloud Shell | Browser terminal with all tools and auth preloaded — fastest way to do labs |
| Terraform `google` provider | Infrastructure as code; what most banks use for GCP |

Handy commands:

```bash
gcloud config list                                  # who and which project am I?
gcloud config set project my-project-id
gcloud services enable bigquery.googleapis.com storage.googleapis.com
gcloud projects get-iam-policy my-project-id --format=json
gcloud iam service-accounts list
bq ls                                               # datasets in current project
gcloud storage ls gs://my-bucket/
```

## 6. Self-check (answer out loud before moving on)

1. Why can a user with `bigquery.dataViewer` on a dataset still not query it?
2. A Dataflow job in project A writes to a BigQuery dataset in project B. Which identity needs which role, where?
3. What is the difference between `serviceAccountUser` and `serviceAccountTokenCreator`?
4. Why should a bank prefer Workload Identity Federation over SA keys for GitHub Actions?
5. Which storage class would you choose for 7-year retention data read once a year, and what is the catch on early deletion?
6. What do you lose if your lab account has no organization?

<details><summary>Answers</summary>

1. Querying runs a job; they also need `bigquery.jobUser` (or similar) on a project to run it in.
2. The Dataflow worker SA needs `bigquery.dataEditor` on the dataset in B and `bigquery.jobUser` in the project where load/query jobs run (usually A). Plus `dataflow.worker` in A.
3. `serviceAccountUser` = attach/run-as the SA on a resource; `serviceAccountTokenCreator` = mint tokens for it (impersonate).
4. No long-lived secret to leak or rotate; short-lived tokens tied to the repo/branch via attribute conditions.
5. Archive; minimum 365-day storage charge and higher retrieval cost.
6. Folders, Org Policy constraints, VPC Service Controls (Access Context Manager), org-level IAM.
</details>
