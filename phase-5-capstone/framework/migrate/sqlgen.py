"""Generate BigQuery SQL from a TableSpec. Pure functions: easy to unit test,
and the generated SQL is printed by `--show-sql` so you can review it."""

from __future__ import annotations

from .config import Config, TableSpec


def fq(project: str, dataset: str, table: str) -> str:
    return f"`{project}.{dataset}.{table}`"


def curated_ddl(cfg: Config, t: TableSpec, schema: list[tuple[str, str]]) -> str:
    cols = ",\n  ".join(f"{name} {bq_type}" for name, bq_type in schema)
    types = dict(schema)
    lines = [f"CREATE TABLE IF NOT EXISTS {fq(cfg.project, cfg.curated_dataset, t.name)} (\n  {cols},\n  _loaded_at TIMESTAMP,\n  _run_id STRING\n)"]
    if t.partition_column:
        pcol = t.partition_column.lower()
        ptype = types.get(pcol)
        if ptype == "DATE":
            lines.append(f"PARTITION BY {pcol}")
        elif ptype in ("DATETIME", "TIMESTAMP"):
            lines.append(f"PARTITION BY DATE({pcol})" if ptype == "TIMESTAMP" else f"PARTITION BY DATETIME_TRUNC({pcol}, DAY)")
        else:
            raise ValueError(f"{t.name}: partition column {pcol} has type {ptype}; need DATE, DATETIME or TIMESTAMP")
    if t.clustering:
        lines.append("CLUSTER BY " + ", ".join(c.lower() for c in t.clustering))
    lines.append(f"OPTIONS (description = 'Migrated from {t.source_table}; loaded by the migration framework')")
    return "\n".join(lines) + ";"


def partition_predicate(alias: str, t: TableSpec, run_date: str) -> str:
    """Predicate restricting rows to the run's day, used for pruning and scoping."""
    col = f"{alias}.{t.watermark_column.lower()}" if alias else t.watermark_column.lower()
    return f"DATE({col}) = DATE '{run_date}'"


def merge_sql(cfg: Config, t: TableSpec, schema: list[tuple[str, str]], run_id: str,
              run_date: str | None) -> str:
    target = fq(cfg.project, cfg.curated_dataset, t.name)
    stage = fq(cfg.project, cfg.raw_dataset, f"{t.name}_stage")
    cols = [name for name, _ in schema]
    keys = [k.lower() for k in t.primary_key]
    non_keys = [c for c in cols if c not in keys]

    on = " AND ".join(f"T.{k} = S.{k}" for k in keys)
    if t.mode == "incremental":
        on += " AND " + partition_predicate("T", t, run_date)

    changed = " OR ".join(f"NOT (T.{c} IS NOT DISTINCT FROM S.{c})" for c in non_keys) or "FALSE"
    update_set = ",\n    ".join([f"{c} = S.{c}" for c in non_keys] +
                                ["_loaded_at = CURRENT_TIMESTAMP()", f"_run_id = '{run_id}'"])
    insert_cols = ", ".join(cols + ["_loaded_at", "_run_id"])
    insert_vals = ", ".join([f"S.{c}" for c in cols] + ["CURRENT_TIMESTAMP()", f"'{run_id}'"])

    dedupe = (
        f"SELECT * FROM {stage}\n"
        f"  QUALIFY ROW_NUMBER() OVER (PARTITION BY {', '.join(keys)} ORDER BY {keys[0]}) = 1"
    )

    sql = (
        f"MERGE {target} AS T\n"
        f"USING (\n  {dedupe}\n) AS S\n"
        f"ON {on}\n"
        f"WHEN MATCHED AND ({changed}) THEN\n"
        f"  UPDATE SET\n    {update_set}\n"
        f"WHEN NOT MATCHED BY TARGET THEN\n"
        f"  INSERT ({insert_cols})\n  VALUES ({insert_vals})"
    )
    if t.mode == "full":
        # Full refresh semantics: rows deleted at the source are deleted in BigQuery.
        sql += "\nWHEN NOT MATCHED BY SOURCE THEN\n  DELETE"
    else:
        # Only rows of this day that vanished from the source are deleted.
        sql += f"\nWHEN NOT MATCHED BY SOURCE AND {partition_predicate('T', t, run_date)} THEN\n  DELETE"
    return sql + ";"


def target_metrics_sql(cfg: Config, t: TableSpec, run_date: str | None) -> str:
    """One row of metrics on the curated table, matching extract.source_metrics_query."""
    table = fq(cfg.project, cfg.curated_dataset, t.name)
    return _metrics_select(t, table, run_date, dialect="bigquery")


def _metrics_select(t: TableSpec, table: str, run_date: str | None, dialect: str) -> str:
    """Target side only; the source side is built with SQLAlchemy in extract.source_metrics_query."""
    key = t.primary_key[0].lower()
    parts = [
        "COUNT(*) AS row_count",
        f"COUNT(DISTINCT {key}) AS distinct_keys",
    ]
    for c in t.recon.sum_columns:
        c = c.lower()
        cast = f"CAST({c} AS BIGNUMERIC)" if dialect == "bigquery" else c
        parts.append(f"SUM({cast}) AS sum_{c}")
    for c in t.recon.null_check_columns:
        c = c.lower()
        parts.append(f"SUM(CASE WHEN {c} IS NULL THEN 1 ELSE 0 END) AS nulls_{c}")
    where = ""
    if t.mode == "incremental":
        where = f"\nWHERE DATE({t.watermark_column.lower()}) = DATE '{run_date}'"
    return f"SELECT\n  " + ",\n  ".join(parts) + f"\nFROM {table}{where}"
