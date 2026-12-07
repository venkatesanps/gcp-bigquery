"""Extract one table (or one day of it) from the legacy database to Parquet.

- Types are preserved: DECIMAL stays decimal (never float), dates and datetimes
  keep their meaning. See typemap.py for the mapping rules.
- Output path: {landing}/{table}/run_date={YYYY-MM-DD}/part-00000.parquet
  (full-mode tables use run_date of the run too, as a snapshot label).
- A manifest.json beside the data records the source-side reconciliation metrics,
  computed by SQL on the source at extraction time.
"""

from __future__ import annotations

import datetime as dt
import json
from decimal import Decimal, ROUND_HALF_UP

import pyarrow as pa
import pyarrow.parquet as pq
from pyarrow import fs as pafs
import sqlalchemy.types as sat
from sqlalchemy import MetaData, Table, case, create_engine, distinct, func, select

from .config import Config, TableSpec
from .typemap import bigquery_schema

ARROW_TYPES = {
    "INT64": pa.int64(),
    "FLOAT64": pa.float64(),
    "NUMERIC": pa.decimal128(38, 9),
    "BIGNUMERIC": pa.decimal256(76, 38),
    "BOOL": pa.bool_(),
    "STRING": pa.string(),
    "BYTES": pa.binary(),
    "DATE": pa.date32(),
    "DATETIME": pa.timestamp("us"),
    "TIMESTAMP": pa.timestamp("us", tz="UTC"),
    "TIME": pa.time64("us"),
    "JSON": pa.string(),
}
_SCALE = {"NUMERIC": Decimal("1e-9"), "BIGNUMERIC": Decimal("1e-38")}


def landing_dir(cfg: Config, t: TableSpec, run_date: str) -> str:
    return f"{cfg.landing_uri}/{t.name}/run_date={run_date}"


def _coerce(value, bq_type: str):
    if value is None:
        return None
    if bq_type in _SCALE:
        return Decimal(str(value)).quantize(_SCALE[bq_type], rounding=ROUND_HALF_UP)
    if bq_type == "INT64":
        return int(value)
    if bq_type == "FLOAT64":
        return float(value)
    if bq_type == "STRING":
        return value if isinstance(value, str) else str(value)
    if bq_type == "DATE":
        if isinstance(value, dt.datetime):
            return value.date()
        if isinstance(value, str):
            return dt.date.fromisoformat(value[:10])
        return value
    if bq_type in ("DATETIME", "TIMESTAMP"):
        if isinstance(value, str):
            value = dt.datetime.fromisoformat(value)
        elif isinstance(value, dt.date) and not isinstance(value, dt.datetime):
            value = dt.datetime(value.year, value.month, value.day)
        if bq_type == "TIMESTAMP" and value.tzinfo is None:
            value = value.replace(tzinfo=dt.timezone.utc)
        return value
    return value


def day_bounds(run_date: str, as_date: bool = False) -> dict:
    start = dt.datetime.fromisoformat(run_date)
    end = start + dt.timedelta(days=1)
    if as_date:
        return {"day_start": start.date(), "day_end": end.date()}
    return {"day_start": start, "day_end": end}


def column(table: Table, name: str):
    """Case-insensitive column lookup: Oracle reports UPPERCASE, Postgres lowercase."""
    for c in table.columns:
        if c.name.lower() == name.lower():
            return c
    raise KeyError(f"column {name!r} not found in {table.name}: {[c.name for c in table.columns]}")


def day_filter(table: Table, t: TableSpec, run_date: str):
    col = column(table, t.watermark_column)
    is_date_only = isinstance(col.type, sat.Date) and not isinstance(col.type, sat.DateTime)
    bounds = day_bounds(run_date, as_date=is_date_only)
    return (col >= bounds["day_start"]) & (col < bounds["day_end"])


def source_metrics_query(table: Table, t: TableSpec, run_date: str):
    """Same metrics as sqlgen.target_metrics_sql, built with SQLAlchemy so identifiers
    are quoted correctly for Oracle, Postgres and SQLite."""
    key = column(table, t.primary_key[0])
    cols = [func.count().label("row_count"), func.count(distinct(key)).label("distinct_keys")]
    for c in t.recon.sum_columns:
        cols.append(func.sum(column(table, c)).label(f"sum_{c.lower()}"))
    for c in t.recon.null_check_columns:
        cols.append(func.sum(case((column(table, c).is_(None), 1), else_=0)).label(f"nulls_{c.lower()}"))
    query = select(*cols).select_from(table)
    if t.mode == "incremental":
        query = query.where(day_filter(table, t, run_date))
    return query


def reflect(engine, t: TableSpec, overrides: dict | None = None):
    table = Table(t.source_table, MetaData(), autoload_with=engine)
    cols = [(c.name, c.type) for c in table.columns]
    schema = bigquery_schema(cols, engine.dialect.name, overrides if overrides is not None else t.type_overrides)
    return table, schema


def extract_table(cfg: Config, t: TableSpec, run_date: str, run_id: str, chunk_rows: int = 50_000) -> dict:
    engine = create_engine(cfg.source_url)
    table, schema = reflect(engine, t)
    arrow_schema = pa.schema([(name, ARROW_TYPES[bq]) for name, bq in schema])

    query = select(table)
    if t.mode == "incremental":
        query = query.where(day_filter(table, t, run_date))

    out_dir = landing_dir(cfg, t, run_date)
    filesystem, base_path = pafs.FileSystem.from_uri(out_dir)
    filesystem.create_dir(base_path, recursive=True)
    data_path = f"{base_path}/part-00000.parquet"

    rows_written = 0
    with engine.connect() as conn, filesystem.open_output_stream(data_path) as sink:
        writer = pq.ParquetWriter(sink, arrow_schema, compression="snappy")
        result = conn.execution_options(stream_results=True).execute(query)
        while True:
            chunk = result.fetchmany(chunk_rows)
            if not chunk:
                break
            columns = list(zip(*chunk))
            arrays = [
                pa.array([_coerce(v, bq) for v in columns[i]], type=ARROW_TYPES[bq])
                for i, (_, bq) in enumerate(schema)
            ]
            writer.write_table(pa.Table.from_arrays(arrays, schema=arrow_schema))
            rows_written += len(chunk)
        writer.close()

        metrics_row = conn.execute(source_metrics_query(table, t, run_date)).mappings().one()

    manifest = {
        "run_id": run_id,
        "table": t.name,
        "source_table": t.source_table,
        "run_date": run_date,
        "mode": t.mode,
        "rows_written": rows_written,
        "files": [f"{out_dir}/part-00000.parquet"],
        "schema": [{"name": n, "type": ty} for n, ty in schema],
        "source_metrics": {k.lower(): _jsonable(v) for k, v in metrics_row.items()},
        "extracted_at": dt.datetime.now(dt.timezone.utc).isoformat(),
    }
    with filesystem.open_output_stream(f"{base_path}/manifest.json") as fh:
        fh.write(json.dumps(manifest, indent=2).encode("utf-8"))
    return manifest


def _jsonable(v):
    if isinstance(v, Decimal):
        return str(v)
    if isinstance(v, (dt.date, dt.datetime)):
        return v.isoformat()
    return v


def read_manifest(cfg: Config, t: TableSpec, run_date: str) -> dict:
    filesystem, base_path = pafs.FileSystem.from_uri(landing_dir(cfg, t, run_date))
    with filesystem.open_input_stream(f"{base_path}/manifest.json") as fh:
        return json.loads(fh.read().decode("utf-8"))
