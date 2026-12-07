"""Command line for the migration framework.

  python -m migrate seed    --url sqlite:///legacy.db --days 3
  python -m migrate change  --url sqlite:///legacy.db --run-date 2026-03-02
  python -m migrate run     --config config/tables.yaml --all --run-date 2026-03-01 [--local] [--show-sql]
  python -m migrate sql     --config config/tables.yaml --table transactions --run-date 2026-03-01

Exit code 0 = every table loaded and reconciled; 1 = any failure (Airflow-friendly).
"""

from __future__ import annotations

import argparse
import datetime as dt
import logging
import sys
import uuid

from sqlalchemy import create_engine

from .config import load_config
from .extract import extract_table, reflect
from .reconcile import bigquery_target_metrics, compare, local_target_metrics, write_results
from .seed import apply_source_changes, seed
from .sqlgen import curated_ddl, merge_sql, target_metrics_sql


def cmd_run(args) -> int:
    cfg = load_config(args.config)
    tables = cfg.tables if args.all else [cfg.table(args.table)]
    run_id = args.run_id or f"run-{dt.datetime.now(dt.timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"
    failed = []
    for t in tables:
        print(f"\n=== {t.name} ({t.mode}) run_date={args.run_date} run_id={run_id}")
        try:
            manifest = extract_table(cfg, t, args.run_date, run_id)
            print(f"extracted {manifest['rows_written']} rows -> {manifest['files'][0]}")
            if args.local:
                target = local_target_metrics(cfg, t, args.run_date)
            else:
                from .load import load_and_merge  # needs google-cloud-bigquery

                stats = load_and_merge(cfg, t, manifest, run_id, args.run_date, show_sql=args.show_sql)
                print(f"loaded {stats['stage_rows']} rows to stage; MERGE affected {stats['merge_affected_rows']}")
                target = bigquery_target_metrics(cfg, t, args.run_date)
            results = compare(t, manifest["source_metrics"], target)
            for r in results:
                print(f"  {r['status']:4}  {r['metric']:<22} source={r['source_value']:<16} target={r['target_value']}")
            if not args.local:
                write_results(cfg, t, run_id, args.run_date, results)
            if any(r["status"] == "FAIL" for r in results):
                failed.append(t.name)
        except Exception as err:  # noqa: BLE001 — report and continue with other tables
            logging.exception("table %s failed", t.name)
            print(f"  ERROR {type(err).__name__}: {err}")
            failed.append(t.name)
    print(f"\n{len(tables) - len(failed)}/{len(tables)} tables reconciled" + (f"; FAILED: {failed}" if failed else ""))
    return 1 if failed else 0


def cmd_sql(args) -> int:
    cfg = load_config(args.config)
    t = cfg.table(args.table)
    _, schema = reflect(create_engine(cfg.source_url), t)
    print("-- curated DDL\n" + curated_ddl(cfg, t, schema))
    print("\n-- MERGE\n" + merge_sql(cfg, t, schema, "RUN_ID", args.run_date))
    print("\n-- target reconciliation\n" + target_metrics_sql(cfg, t, args.run_date) + ";")
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="python -m migrate", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("seed", help="create and fill the legacy source schema")
    s.add_argument("--url", default="sqlite:///legacy.db")
    s.add_argument("--start-date", default="2026-03-01")
    s.add_argument("--days", type=int, default=3)

    c = sub.add_parser("change", help="simulate a day of source updates, deletes and inserts")
    c.add_argument("--url", default="sqlite:///legacy.db")
    c.add_argument("--run-date", required=True)

    r = sub.add_parser("run", help="extract, load, merge and reconcile")
    r.add_argument("--config", required=True)
    grp = r.add_mutually_exclusive_group(required=True)
    grp.add_argument("--table")
    grp.add_argument("--all", action="store_true")
    r.add_argument("--run-date", required=True, help="YYYY-MM-DD")
    r.add_argument("--run-id")
    r.add_argument("--local", action="store_true", help="skip BigQuery; reconcile against the Parquet files")
    r.add_argument("--show-sql", action="store_true")

    q = sub.add_parser("sql", help="print the generated DDL, MERGE and reconciliation SQL")
    q.add_argument("--config", required=True)
    q.add_argument("--table", required=True)
    q.add_argument("--run-date", default="2026-03-01")

    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(name)s: %(message)s")

    if args.cmd == "seed":
        seed(args.url, args.start_date, args.days)
        return 0
    if args.cmd == "change":
        apply_source_changes(args.url, args.run_date)
        return 0
    if args.cmd == "run":
        return cmd_run(args)
    return cmd_sql(args)


if __name__ == "__main__":
    sys.exit(main())
