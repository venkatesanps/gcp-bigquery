# Phase 4 lab — protect a PII column end to end

**Time:** about 8 hours across 2 weeks · **Cost:** under $1 (one KMS key, a few scans and small queries)

You will codify the controls in Terraform, then prove each one by querying as yourself and as a test analyst.

| Lab | File | Control | Time |
| --- | --- | --- | --- |
| 4.0 | `terraform/` | Taxonomy, masking, analyst SA, CMEK, authorized view, audit sink, DQ scan | 1 h |
| 4.1 | `sql/01_load_customer_pii.sql` | Synthetic PII in a tagged table | 15 min |
| 4.2 | `scripts/02_row_access_policy.sh` | Row-level security | 30 min |
| 4.3 | `scripts/03_test_as_analyst.sh` | Prove column, row and view controls | 1 h |
| 4.4 | `scripts/04_cmek_test.sh` | Revoke a key, watch queries fail | 45 min |
| 4.5 | `scripts/05_vpc_sc_dry_run.sh` | Perimeter in dry-run mode (needs an organization) | 1 h |
| 4.6 | `scripts/06_data_quality.sh` | Data quality and profile scans | 1 h |
| 4.7 | `sql/07_audit_queries.sql` | Who read the SSN column? | 45 min |
| 4.8 | console | Sensitive Data Protection discovery, lineage graph | 1 h |

## 4.0 Apply the controls

```bash
cd phase-1-foundations/terraform && terraform apply     # picks up the extra APIs added for this phase
cd ../../phase-4-governance/terraform
cp terraform.tfvars.example terraform.tfvars            # same project_id and my_email as Phase 1
terraform init && terraform plan
terraform apply
```

Read the plan before applying and map each resource to a layer in NOTES §1. If the data quality scan fails to create because `card_txn` is missing, rerun lab 2.1 first.

## 4.1 – 4.3 Column and row security

```bash
bq query --use_legacy_sql=false < ../sql/01_load_customer_pii.sql
cd ../scripts && chmod +x *.sh
./02_row_access_policy.sh
./03_test_as_analyst.sh
```

Expected from `03_test_as_analyst.sh`:

| Check | You | Analyst |
| --- | --- | --- |
| `ssn` | clear text | last four characters only |
| `email`, `phone` | clear text | SHA-256 hashes |
| Rows | all 8 states | TX only |
| `card_txn` base table | readable | Access Denied |
| `dev_shared.v_daily_state_spend` | readable | readable (authorized view) |

Exercises:
1. Remove the analyst's Masked Reader binding on `mask_ssn` (comment it out in `main.tf`, apply). Rerun. What does the analyst get now for `ssn`? What about `SELECT * EXCEPT (ssn)`?
2. Drop the `owner_all_rows` policy (`DROP ROW ACCESS POLICY owner_all_rows ON dev_curated.customer_pii`). How many rows do *you* see? Why? Put it back.
3. Add a dynamic row policy: create `dev_curated.entitlements(principal STRING, state STRING)` and a policy with `FILTER USING (state IN (SELECT state FROM dev_curated.entitlements WHERE principal = SESSION_USER()))`. Grant it to the analyst and test.

## 4.4 CMEK

```bash
./04_cmek_test.sh
```

Watch for the failure after the key version is disabled, then re-enable it. Do **not** destroy a key version. Then open Cloud KMS → the key → **Logs**: every decrypt by BigQuery is there.

## 4.5 VPC Service Controls (organization required)

With a Gmail-only account, skip to the questions at the end of this section.

```bash
./05_vpc_sc_dry_run.sh <ORG_ID> <SECOND_PROJECT_ID>
```

Read the violation log entry and find: the principal, the service, the method (`tables.copy` or similar), and `dryRun: true`. Then delete the dry-run perimeter.

Questions to answer either way:
- Why roll out in dry-run first?
- A reporting project outside the perimeter must read one dataset. Which perimeter feature allows that without opening everything? (Ingress rule.)

## 4.6 Data quality

```bash
./06_data_quality.sh
```

Open BigQuery → `dev_curated.card_txn` → **Data quality** and **Data profile** tabs. Then follow the script's last block: corrupt a day, rerun, read which rules failed, and restore with time travel.

## 4.7 Audit

Run `03_test_as_analyst.sh` again so there is fresh activity, wait five minutes, then run the queries in `sql/07_audit_queries.sql`. Your account and the analyst should both appear as readers of `ssn` — the analyst's read is logged even though they only saw masked values.

## 4.8 In the console

1. **Lineage:** BigQuery → `dev_curated.fct_daily_category` (from the Dataform lab) → Lineage tab. Follow it back to `card_txn_flat`. If the graph is empty, rerun the Dataform workflow now that the Data Lineage API is enabled.
2. **Sensitive Data Protection:** Security → Sensitive Data Protection → Discovery → create a BigQuery discovery scan for this project. When it finishes, check that it flagged `customer_pii.ssn`, `email` and `phone`.

## Done when

- [ ] `03_test_as_analyst.sh` output matches the expected table above
- [ ] You saw a query fail with the CMEK key disabled, and recover
- [ ] You can explain VPC-SC and dry-run mode, with or without running it
- [ ] A data quality run failed after your corruption and passed after the restore
- [ ] The audit query lists who read `ssn`
- [ ] You can walk through, without notes, how an SSN is protected from ingestion to an analyst's query

## Clean up

```bash
cd ../terraform && terraform destroy
```

The KMS key ring stays (key rings cannot be deleted); destroyed key versions are scheduled for deletion and stop billing.
