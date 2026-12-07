"""Framework tests. No GCP needed: SQLite stands in for the legacy database and
--local mode reconciles against the Parquet files. Run from the framework folder:
    python -m pytest -q tests/
"""

import os
import sys

import pytest
import sqlalchemy.types as sat
from sqlalchemy.dialects import oracle

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from migrate.__main__ import main  # noqa: E402
from migrate.config import load_config  # noqa: E402
from migrate.sqlgen import curated_ddl, merge_sql, target_metrics_sql  # noqa: E402
from migrate.typemap import bigquery_type  # noqa: E402

CONFIG = os.path.join(os.path.dirname(__file__), "..", "config", "tables.yaml")


@pytest.fixture()
def env(tmp_path, monkeypatch):
    db = tmp_path / "legacy.db"
    monkeypatch.setenv("GCP_PROJECT", "demo-project")
    monkeypatch.setenv("SOURCE_URL", f"sqlite:///{db}")
    monkeypatch.setenv("LANDING_URI", str(tmp_path / "landing"))
    return {"url": f"sqlite:///{db}", "landing": tmp_path / "landing"}


# ---------------------------------------------------------------- type mapping
@pytest.mark.parametrize("sa_type, dialect, expected", [
    (sat.Integer(), "", "INT64"),
    (sat.Numeric(12, 2), "", "NUMERIC"),
    (sat.Numeric(10, 0), "", "INT64"),
    (sat.Numeric(38, 12), "", "BIGNUMERIC"),
    (sat.Numeric(), "oracle", "BIGNUMERIC"),        # Oracle NUMBER with no precision
    (sat.Date(), "postgresql", "DATE"),
    (oracle.DATE(), "oracle", "DATETIME"),           # Oracle DATE carries a time
    (sat.DateTime(), "", "DATETIME"),
    (sat.DateTime(timezone=True), "", "TIMESTAMP"),
    (sat.String(10), "", "STRING"),
    (sat.LargeBinary(), "", "BYTES"),
    (sat.Float(), "", "FLOAT64"),
])
def test_type_mapping(sa_type, dialect, expected):
    assert bigquery_type(sa_type, dialect) == expected


# ---------------------------------------------------------------- SQL generation
def test_generated_sql(env):
    cfg = load_config(CONFIG)
    t = cfg.table("transactions")
    schema = [("txn_id", "STRING"), ("customer_id", "INT64"), ("txn_ts", "DATETIME"),
              ("txn_date", "DATE"), ("amount", "NUMERIC"), ("status", "STRING")]

    ddl = curated_ddl(cfg, t, schema)
    assert "PARTITION BY txn_date" in ddl
    assert "CLUSTER BY customer_id, status" in ddl

    merge = merge_sql(cfg, t, schema, "R1", "2026-03-01")
    assert "ON T.txn_id = S.txn_id AND DATE(T.txn_date) = DATE '2026-03-01'" in merge
    assert "NOT (T.amount IS NOT DISTINCT FROM S.amount)" in merge
    assert "WHEN NOT MATCHED BY SOURCE AND DATE(T.txn_date) = DATE '2026-03-01' THEN" in merge

    full = merge_sql(cfg, cfg.table("customers"), [("customer_id", "INT64"), ("state", "STRING")], "R1", "2026-03-01")
    assert "WHEN NOT MATCHED BY SOURCE THEN\n  DELETE" in full

    recon = target_metrics_sql(cfg, t, "2026-03-01")
    assert "SUM(CAST(amount AS BIGNUMERIC)) AS sum_amount" in recon
    assert "WHERE DATE(txn_date) = DATE '2026-03-01'" in recon


def test_config_validation(env, tmp_path):
    bad = tmp_path / "bad.yaml"
    bad.write_text(open(CONFIG).read().replace("watermark_column: txn_date", "watermark_column: null"))
    with pytest.raises(ValueError, match="watermark_column"):
        load_config(str(bad))


# ---------------------------------------------------------------- end to end, local
def test_local_end_to_end(env, capsys):
    assert main(["seed", "--url", env["url"], "--days", "2"]) == 0
    assert main(["run", "--config", CONFIG, "--all", "--run-date", "2026-03-01", "--local"]) == 0
    out = capsys.readouterr().out
    assert "2/2 tables reconciled" in out
    assert "FAIL" not in out
    assert (env["landing"] / "transactions" / "run_date=2026-03-01" / "manifest.json").exists()

    # A day of source changes, then the next day's run must still reconcile.
    assert main(["change", "--url", env["url"], "--run-date", "2026-03-02"]) == 0
    assert main(["run", "--config", CONFIG, "--all", "--run-date", "2026-03-02", "--local"]) == 0
    out = capsys.readouterr().out
    assert "extracted 2025 rows" in out          # 2,000 seeded + 25 late arrivals
    assert "extracted 4990 rows" in out          # 5,000 customers - 10 deleted


def test_reconcile_detects_lost_rows(env, capsys):
    """Tamper with the landed file and prove reconciliation catches it."""
    import pyarrow.parquet as pq

    from migrate.config import load_config as lc
    from migrate.extract import extract_table
    from migrate.reconcile import compare, local_target_metrics

    main(["seed", "--url", env["url"], "--days", "1"])
    cfg = lc(CONFIG)
    t = cfg.table("transactions")
    manifest = extract_table(cfg, t, "2026-03-01", "R-test")
    path = env["landing"] / "transactions" / "run_date=2026-03-01" / "part-00000.parquet"
    table = pq.read_table(path)
    pq.write_table(table.slice(0, table.num_rows - 1), path)      # drop one row

    results = {r["metric"]: r["status"] for r in compare(t, manifest["source_metrics"],
                                                           local_target_metrics(cfg, t, "2026-03-01"))}
    assert results["row_count"] == "FAIL"
    assert results["sum_amount"] == "FAIL"
