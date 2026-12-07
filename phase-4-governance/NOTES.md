# Phase 4 — Governance and security for a bank (weeks 9–10)

Goal: explain, end to end, how a PII column is protected from ingestion to the analyst's query, using GCP's controls. Your JPMorgan experience is the advantage here: the controls are familiar, the names are new.

Product names: Dataplex Universal Catalog is now **Knowledge Catalog**. The API, `gcloud dataplex` commands and IAM role names are unchanged. **Data Catalog** (the old service) began a phased shutdown on June 1, 2026 — but BigQuery **policy tags** are still created as Data Catalog taxonomies, so you will see "Data Catalog" in role names like `roles/datacatalog.categoryFineGrainedReader`.

---

## 1. Defense in depth — the layers

```
Org Policy           what may exist at all (regions, no public IPs, no SA keys)
VPC Service Controls where data may flow (perimeter around projects)
IAM                  who may access which resource (project, dataset, table)
Row access policies  which rows a principal sees
Policy tags          which columns a principal sees in clear text
Data masking         what everyone else sees in those columns
Authorized views     curated access without base-table access
CMEK                 who controls the encryption key (and can revoke it)
Audit logs           who did what, provably
Data quality, lineage, catalog: whether the data can be trusted and traced
```

Interview tip: when asked "how would you secure X in BigQuery?", walk the layers top to bottom. Most candidates stop at IAM.

## 2. Column-level security and masking

1. Create a **taxonomy** (e.g. `pii`) with **policy tags** (`pii_high`, `pii_medium`) — taxonomy location must match the data's location (`us` for US multi-region).
2. Attach a tag to a column in the table schema.
3. Grant **Fine-Grained Reader** on the tag to people who may see clear text.
4. Create a **data policy** (masking rule) on the tag and grant **Masked Reader** to people who should see masked values. Predefined rules include SHA-256 hash, last four characters, first four characters, email mask, date-year mask, nullify, and default value; custom masking routines are possible too.
5. Everyone else gets an access-denied error when they select the column (`SELECT * EXCEPT (ssn)` still works).

Facts worth knowing:
- Tags apply to every table where the column is tagged — manage access once per classification, not per table.
- Masked hashes are consistent, so analysts can still join and count distinct on a hashed email.
- These controls need Enterprise or Enterprise Plus edition (or on-demand billing); Standard edition lacks them.
- An alternative to policy tags exists: **data governance tags** based on Resource Manager tags.

## 3. Row-level security

```sql
CREATE ROW ACCESS POLICY tx_only ON ds.customers
GRANT TO ('group:tx-analysts@bank.com')
FILTER USING (state = 'TX');
```

- Once a table has **any** row access policy, a principal not granted by some policy sees **zero rows**. Always add an "all rows" policy for owners and pipelines.
- Policies are additive: a user in two policies sees the union.
- `SESSION_USER()` in a filter enables dynamic patterns (filter against an entitlements table).
- Row policies also apply to queries through views.

## 4. Authorized views, datasets and routines

- **Authorized view:** a view in dataset B is granted access to dataset A. Consumers need access to B only. Classic way to share aggregates or filtered data.
- **Authorized dataset:** authorize all views in dataset B at once.
- **Authorized routine:** the same for table functions and UDFs (parameterized access).
- Compare: Snowflake secure views. In BigQuery, view text is visible to viewers unless you restrict `bigquery.tables.get`.

## 5. Encryption: Google-managed keys vs CMEK

| | Google-managed (default) | CMEK (Cloud KMS) |
| --- | --- | --- |
| Who holds the key | Google | You, in Cloud KMS (or an external key manager via Cloud EKM) |
| Revoke access | No | Disable or destroy the key version: data becomes unreadable |
| Audit | Standard logs | Every key use logged in Cloud KMS |
| Edition | Any | Enterprise / Enterprise Plus / on-demand |

- Key location must match data location (`us` key for `US` datasets).
- The **BigQuery service account** for the project needs `cloudkms.cryptoKeyEncrypterDecrypter` on the key.
- Set a **dataset default key** so new tables are encrypted automatically; the same applies to GCS buckets, Pub/Sub topics, Dataflow (`--dataflow_kms_key`) and Spark batches.
- Org Policy `constraints/gcp.restrictNonCmekServices` can require CMEK for chosen services.

## 6. VPC Service Controls

- A **service perimeter** around projects. Restricted services (BigQuery, GCS...) can only be called from inside the perimeter or from allowed **access levels** (IP ranges, devices, identities).
- Stops **exfiltration by people who have IAM access**: a valid user still cannot copy a table to a project outside the perimeter.
- **Ingress/egress rules** allow specific cross-perimeter flows (e.g. a reporting project reading one dataset).
- **Dry-run mode** logs violations without blocking — how banks roll perimeters out.
- Needs an organization. Not available on a Gmail-only account.

IAM answers "who"; VPC-SC answers "from where and to where". Interviewers like that sentence.

## 7. Org Policy constraints worth naming

- `constraints/gcp.resourceLocations` — data only in approved regions (data residency)
- `constraints/iam.disableServiceAccountKeyCreation` — no downloadable keys
- `constraints/storage.publicAccessPrevention` — no public buckets
- `constraints/compute.vmExternalIpAccess` — no external IPs on VMs (and Dataflow workers)
- `constraints/gcp.restrictNonCmekServices` — CMEK required

## 8. Knowledge Catalog (Dataplex)

- **Catalog:** search and metadata for BigQuery, GCS, Spanner, and imported external sources (Oracle and MySQL connectors are in preview); business glossary; **aspects** (custom metadata).
- **Data profiling:** column statistics, null %, distinct values, top values.
- **Auto data quality:** declarative rules — non-null, range, set, regex, uniqueness, statistic range, row condition, table condition, SQL assertion — with thresholds and dimensions (completeness, validity, uniqueness...). Results publish to BigQuery and the catalog; failures can alert.
- **Data lineage:** captured automatically for BigQuery jobs, Spark and Airflow once the Data Lineage API is on; column-level lineage for BigQuery. Shows upstream and downstream impact of a change.
- **Data products:** curated packages of assets with owners and access.

## 9. Sensitive Data Protection (formerly Cloud DLP)

- **Discovery:** scans BigQuery and GCS at org/project level and profiles where sensitive data lives (SSNs, card numbers...), with risk scores.
- **Inspection and de-identification:** redact, mask, tokenize (format-preserving encryption, deterministic encryption), date shifting.
- Common bank pattern: discovery → auto-suggest policy tags → masking policies.

## 10. Audit logs

| Log | Contains | Default |
| --- | --- | --- |
| Admin Activity | config changes: IAM, schema, datasets | Always on, free |
| Data Access | reads and writes of data | On by default for BigQuery |
| System Event | Google-initiated actions | Always on |
| Policy Denied | VPC-SC and Org Policy denials | On |

Export with a **log sink** to BigQuery for long-term analysis ("who read the SSN column last quarter?"), or to GCS with a retention lock for regulatory retention.

## Self-check

1. An analyst runs `SELECT *` on a table with a tagged SSN column. They have Masked Reader. What do they see? What if they have neither Masked Reader nor Fine-Grained Reader?
2. You add a row access policy for the TX analyst team. Next morning the nightly pipeline's reconciliation fails with zero rows. Why?
3. A user with BigQuery Data Viewer copies a table into their personal project. Which control would have stopped it?
4. What exactly happens to queries if the CMEK key version is disabled? Destroyed?
5. How do you prove to an auditor who saw clear-text SSNs in Q3?
6. Name three data quality rules you would put on a card transactions table and their dimensions.

<details><summary>Answers</summary>

1. Masked values per the data policy (e.g. last four characters). With neither role, the query fails with access denied on that column; `SELECT * EXCEPT (ssn)` works.
2. Once any row access policy exists, principals not granted by a policy see no rows — the pipeline SA needs a policy (e.g. `FILTER USING (TRUE)`).
3. VPC Service Controls (perimeter restricting BigQuery to the project set).
4. Disabled: queries and loads fail until re-enabled. Destroyed (after the scheduled destruction period): data is permanently unrecoverable.
5. Data Access audit logs exported to BigQuery: `tableDataRead.fields` per principal, joined with who held Fine-Grained Reader on the tag at the time (Admin Activity logs for IAM changes).
6. `txn_id` uniqueness (UNIQUENESS); `card_id` non-null (COMPLETENESS); `amount_usd` range 0.01–10,000 (VALIDITY); `status` in a set (VALIDITY); daily row count within a range of the trailing average (statistic range / SQL assertion).
</details>
