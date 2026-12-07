# Phase 1 lab — a least-privilege lab project with Terraform

**Time:** about 4 hours · **Cost:** close to $0 (buckets and datasets are empty)

You will build the environment every later phase uses: one project, a landing bucket, `raw` and `curated` BigQuery datasets, and a pipeline service account that can only do its job. Then you prove the permissions with a probe script.

## Before you start

- A Google account with the GCP free trial ($300 credit) or a billing account.
- Use **Cloud Shell** (console → `>_` icon). It has `gcloud`, `bq`, `terraform` and auth ready. Locally you need the Google Cloud SDK, Terraform ≥ 1.6, and `gcloud auth application-default login`.
- A personal Gmail account has **no organization**, so folders, Org Policy and VPC Service Controls are unavailable. That is fine for Phases 1–3. For Phase 4's VPC-SC step you need an organization (Cloud Identity Free on a domain you own), or you do that step as a read-and-explain exercise.

## Step 1 — Create the project

```bash
gcloud billing accounts list                      # copy the ACCOUNT_ID
cd phase-1-foundations/scripts
./setup_project.sh vps-gcp-lab-$RANDOM <BILLING_ACCOUNT_ID>
```

Project IDs are globally unique, hence the random suffix. Note the ID; every later lab uses it.

## Step 2 — Explore before you automate (15 min)

```bash
gcloud config list
gcloud projects describe "$(gcloud config get-value project)"
gcloud projects get-iam-policy "$(gcloud config get-value project)" --format="table(bindings.role, bindings.members)"
gcloud services list --enabled
```

Write down: your project number, which roles you hold, and which APIs are on.

## Step 3 — Build with Terraform

```bash
cd ../terraform
cp terraform.tfvars.example terraform.tfvars      # set project_id, my_email, billing_account
terraform init
terraform plan                                    # read every resource before applying
terraform apply
```

Read `main.tf` while it runs. For each resource, name the AWS equivalent.

## Step 4 — Prove least privilege

Wait two minutes for IAM to propagate, then:

```bash
cd ../scripts
./test_least_privilege.sh
```

Expected output: three `PASS` lines. If test 1 fails, wait a minute and rerun (IAM propagation). If test 2 or 3 says FAIL, a role is too broad — find it.

## Step 5 — Break it on purpose (30 min)

1. In `main.tf`, change `pipeline_curated_editor` to `roles/bigquery.dataViewer`. Apply. Rerun the probe. Which test changes?
2. Remove `pipeline_job_user`. Apply. Rerun. Why does test 1 now fail even though the dataset grant is still there? (See NOTES §2.)
3. Revert both and apply.

## Step 6 — GCS lifecycle and storage classes

```bash
BUCKET="$(terraform -chdir=../terraform output -raw raw_bucket)"
gcloud storage buckets describe "gs://${BUCKET}" --format="yaml(lifecycle_config, public_access_prevention, uniform_bucket_level_access)"
echo "hello" | gcloud storage cp - "gs://${BUCKET}/landing/hello.txt"
gcloud storage objects describe "gs://${BUCKET}/landing/hello.txt" --format="value(storage_class)"
```

## Done when

- [ ] `terraform apply` builds the whole environment from an empty project
- [ ] The probe script prints three PASS lines
- [ ] You can explain why a query needs both `jobUser` and `dataViewer`
- [ ] You can draw org → folder → project → dataset and say where each binding in `main.tf` sits

## Clean up

Keep this environment for Phases 2–5. When the course is over: `./teardown.sh --project`.

## Optional: on Google Skills

- "A Tour of Google Cloud Hands-on Labs" (45 min) — part of the Data Engineer Learning Path.
