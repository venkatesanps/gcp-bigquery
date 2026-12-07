"""Compare source metrics (from the extraction manifest) with target metrics.

Target metrics come from BigQuery (curated table) in cloud mode, or from the
Parquet files in --local mode (which still proves the extraction kept every row
and every cent). Results are a list of dicts; in cloud mode they are also
appended to {audit_dataset}.recon_results.
"""

from __future__ import annotations

import datetime as dt
from decimal import Decimal

import pyarrow.compute as pc
import pyarrow.parquet as pq
from pyarrow import fs as pafs

from .config import Config, TableSpec
from .extract import landing_dir
from .sqlgen import target_metrics_sql

RECON_TABLE_SCHEMA = [
    ("run_id", "STRING"), ("table_name", "STRING"), ("run_date", "DATE"), ("metric", "STRING"),
    ("source_value", "STRING"), ("target_value", "STRING"), ("status", "STRING"),
    ("checked_at", "TIMESTAMP"),
]


def _num(v):
    if v is None:
        return None
    return Decimal(str(v))


def compare(t: TableSpec, source: dict, target: dict) -> list[dict]:
    results = []
    for metric, src in source.items():
        tgt = target.get(metric)
        if metric.startswith("sum_"):
            s, g = _num(src), _num(tgt)
            ok = (s is None and g is None) or (s is not None and g is not None and abs(s - g) <= Decimal(str(t.recon.tolerance)))
        else:
            ok = _num(src) == _num(tgt)
        results.append({
            "metric": metric,
            "source_value": None if src is None else str(src),
            "target_value": None if tgt is None else str(tgt),
            "status": "PASS" if ok else "FAIL",
        })
    return results


def local_target_metrics(cfg: Config, t: TableSpec, run_date: str) -> dict:
    """Compute the same metrics from the landed Parquet (no BigQuery needed)."""
    filesystem, base_path = pafs.FileSystem.from_uri(landing_dir(cfg, t, run_date))
    table = pq.read_table(f"{base_path}/part-00000.parquet", filesystem=filesystem)
    key = t.primary_key[0].lower()
    metrics = {
        "row_count": table.num_rows,
        "distinct_keys": pc.count_distinct(table[key]).as_py(),
    }
    for c in t.recon.sum_columns:
        c = c.lower()
        metrics[f"sum_{c}"] = pc.sum(table[c]).as_py()
    for c in t.recon.null_check_columns:
        c = c.lower()
        metrics[f"nulls_{c}"] = table[c].null_count
    return metrics


def bigquery_target_metrics(cfg: Config, t: TableSpec, run_date: str) -> dict:
    from google.cloud import bigquery

    client = bigquery.Client(project=cfg.project, location=cfg.location)
    row = list(client.query(target_metrics_sql(cfg, t, run_date)).result())[0]
    return {k: row[k] for k in row.keys()}


def write_results(cfg: Config, t: TableSpec, run_id: str, run_date: str, results: list[dict]) -> None:
    from google.cloud import bigquery

    client = bigquery.Client(project=cfg.project, location=cfg.location)
    table_id = f"{cfg.project}.{cfg.audit_dataset}.recon_results"
    now = dt.datetime.now(dt.timezone.utc).isoformat()
    rows = [{**r, "run_id": run_id, "table_name": t.name, "run_date": run_date, "checked_at": now} for r in results]
    job_config = bigquery.LoadJobConfig(
        schema=[bigquery.SchemaField(n, ty) for n, ty in RECON_TABLE_SCHEMA],
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        create_disposition=bigquery.CreateDisposition.CREATE_IF_NEEDED,
        time_partitioning=bigquery.TimePartitioning(field="run_date"),
    )
    client.load_table_from_json(rows, table_id, job_config=job_config).result()
