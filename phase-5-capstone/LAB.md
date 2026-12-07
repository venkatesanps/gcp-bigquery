# Phase 5 lab — capstone migration framework and exam prep

**Time:** about 16 hours across 2 weeks · **Cost:** under $1 for the capstone; $200 for the exam

## Part A — run the framework locally (no cloud, 1 hour)

```bash
cd phase-5-capstone/framework
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python -m pytest -q tests/                     # 16 tests pass

export GCP_PROJECT=demo SOURCE_URL=sqlite:///legacy.db LANDING_URI=/tmp/landing
python -m migrate seed --url $SOURCE_URL --days 3
python -m migrate run --config config/tables.yaml --all --run-date 2026-03-01 --local
python -m migrate sql --config config/tables.yaml --table transactions     # review generated SQL
```

Read every PASS line and the generated MERGE. Be able to explain each clause.

## Part B — run it against BigQuery (3 hours)

```bash
PROJECT=$(gcloud config get-value project); BUCKET=${PROJECT}-dev-raw
for ds in mig_raw mig_curated mig_audit; do bq mk --dataset --location=US $PROJECT:$ds; done
gcloud auth application-default login

export GCP_PROJECT=$PROJECT SOURCE_URL=sqlite:///legacy.db LANDING_URI=gs://$BUCKET/migration
python -m migrate run --config config/tables.yaml --all --run-date 2026-03-01 --show-sql
```

Then simulate change and run the next day:

```bash
python -m migrate change --url $SOURCE_URL --run-date 2026-03-02
python -m migrate run --config config/tables.yaml --all --run-date 2026-03-02
```

Check in BigQuery:
- `mig_curated.customers` has 4,990 rows (10 deletes applied by the full-refresh MERGE) and 50 customers with a higher credit limit.
- `mig_curated.transactions` partition 2026-03-02 has 2,025 rows, some `REVERSED`.
- `mig_audit.recon_results` has PASS rows for both runs.
- Rerun 2026-03-02: nothing changes (`merge_affected_rows` is 0). That is idempotency, demonstrated.

## Part C — use a real database engine (optional, 2 hours)

Postgres in Docker is closest to a real migration without a license:

```bash
docker run -d --name legacy -e POSTGRES_PASSWORD=pw -p 5432:5432 postgres:16
pip install "psycopg[binary]"
export SOURCE_URL=postgresql+psycopg://postgres:pw@localhost:5432/postgres
python -m migrate seed --url $SOURCE_URL --days 3
python -m migrate run --config config/tables.yaml --all --run-date 2026-03-01
```

Oracle Database Free also runs in a container (`oracledb` driver, URL `oracle+oracledb://...`). Then the Oracle DATE → DATETIME rule in `typemap.py` matters: verify that times survive.

## Part D — translate a PL/SQL procedure (2 hours)

1. Read `translation/legacy_oracle.sql`. List every construct that needs translating.
2. Write your BigQuery version in a new file without opening `bigquery_solution.sql`.
3. Compare with the solution. Run yours with `CALL` and reconcile it against the base table (query at the bottom of the solution).
4. Write a short "Oracle to BigQuery translation guide" from your list — it is interview material and a good README section.

## Part E — make it yours (4–6 hours)

Pick two extensions from NOTES §3. Then publish:
- README with the architecture diagram, how to run, design choices (NOTES §3), and a cost note.
- Make the repo public only after checking nothing proprietary or personal is in it (no employer code, names, or data).

## Part F — exam preparation (week 12)

| Day | Activity |
| --- | --- |
| 1 | Read the official exam guide end to end; mark any topic you cannot explain |
| 2 | `exam/PRACTICE_QUESTIONS.md` domains 1–2; review wrong answers in the matching NOTES |
| 3 | Domains 3–5; same review |
| 4 | Official sample questions on the certification page |
| 5 | Full-length practice exam, timed (2 hours) |
| 6 | Review every miss against the docs; re-read NOTES §2 cheat sheet |
| 7 | Light review; book the exam for the end of the week if practice scores are ~80%+ |

Also on Google Skills: "Preparing for your Professional Data Engineer Journey" (≈5 h).

## Done when

- [ ] 16 framework tests pass locally
- [ ] Two days migrated to BigQuery with PASS reconciliation, and a rerun changed nothing
- [ ] Your own PL/SQL translation runs and reconciles
- [ ] Two extensions built
- [ ] Capstone README written; repo public
- [ ] Practice score 25/30 or better; exam booked
