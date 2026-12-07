"""Load extracted Parquet into BigQuery and MERGE into the curated table.

Steps per table and run:
  1. LOAD the day's Parquet into {raw_dataset}.{table}_stage  (WRITE_TRUNCATE, explicit schema)
  2. CREATE the curated table if missing (partitioning and clustering from config)
  3. Guard: refuse to MERGE an empty stage for a full-refresh table (it would delete everything)
  4. MERGE stage -> curated (generated SQL; see sqlgen.merge_sql)
"""

from __future__ import annotations

import logging

from .config import Config, TableSpec
from .extract import landing_dir
from .sqlgen import curated_ddl, fq, merge_sql

log = logging.getLogger(__name__)


def _client(cfg: Config):
    from google.cloud import bigquery  # imported lazily so --local runs need no GCP libraries

    return bigquery, bigquery.Client(project=cfg.project, location=cfg.location)


def load_and_merge(cfg: Config, t: TableSpec, manifest: dict, run_id: str, run_date: str,
                   show_sql: bool = False) -> dict:
    bigquery, client = _client(cfg)
    schema = [(c["name"], c["type"]) for c in manifest["schema"]]

    stage_id = f"{cfg.project}.{cfg.raw_dataset}.{t.name}_stage"
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        schema=[bigquery.SchemaField(name, bq_type) for name, bq_type in schema],
        decimal_target_types=["NUMERIC", "BIGNUMERIC"],
    )
    uri = f"{landing_dir(cfg, t, run_date)}/*.parquet"
    log.info("loading %s -> %s", uri, stage_id)
    client.load_table_from_uri(uri, stage_id, job_config=job_config).result()
    stage_rows = client.get_table(stage_id).num_rows
    log.info("stage rows: %s (manifest says %s)", stage_rows, manifest["rows_written"])

    if stage_rows != manifest["rows_written"]:
        raise RuntimeError(f"{t.name}: stage has {stage_rows} rows but extraction wrote {manifest['rows_written']}")
    if t.mode == "full" and stage_rows == 0:
        raise RuntimeError(f"{t.name}: empty stage for a full-refresh table; refusing to MERGE (it would delete every row)")

    ddl = curated_ddl(cfg, t, schema)
    merge = merge_sql(cfg, t, schema, run_id, run_date)
    if show_sql:
        print(ddl, "\n\n", merge, sep="")
    client.query(ddl).result()
    job = client.query(merge)
    job.result()
    affected = job.num_dml_affected_rows
    log.info("merge into %s affected %s rows", fq(cfg.project, cfg.curated_dataset, t.name), affected)
    return {"stage_rows": stage_rows, "merge_affected_rows": affected}
