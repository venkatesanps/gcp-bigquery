"""Create a small 'legacy' banking schema to migrate from.

Works with any SQLAlchemy URL:
  sqlite:///legacy.db                                   (no server; default for local runs)
  postgresql+psycopg://user:pw@localhost:5432/legacy    (docker run postgres)
  oracle+oracledb://user:pw@localhost:1521/?service_name=FREEPDB1  (Oracle Free container)

Tables (UPPERCASE, Oracle style):
  CUSTOMERS     full refresh each run         ~5,000 rows
  TRANSACTIONS  incremental by TXN_DATE       ~2,000 rows per day
"""

from __future__ import annotations

import datetime as dt
import random
from decimal import Decimal

from sqlalchemy import (
    CHAR, Column, Date, DateTime, Integer, MetaData, Numeric, String, Table, create_engine, insert,
)

STATES = ["TX", "NC", "CA", "NY", "FL", "AZ", "IL", "GA"]
MERCHANTS = ["CORNER GROCERY", "FUEL STOP 22", "AIRLINE CO", "CAFE NORTH", "WEB SHOP", "CITY POWER"]


def build_metadata() -> tuple[MetaData, Table, Table]:
    md = MetaData()
    customers = Table(
        "CUSTOMERS", md,
        Column("CUSTOMER_ID", Integer, primary_key=True),
        Column("FULL_NAME", String(100)),
        Column("STATE", CHAR(2)),
        Column("CREDIT_LIMIT", Numeric(12, 2)),
        Column("OPENED_DATE", Date),
        Column("EMAIL", String(200)),
    )
    transactions = Table(
        "TRANSACTIONS", md,
        Column("TXN_ID", String(20), primary_key=True),
        Column("CUSTOMER_ID", Integer),
        Column("TXN_TS", DateTime),
        Column("TXN_DATE", Date),
        Column("AMOUNT", Numeric(14, 2)),
        Column("CURRENCY", CHAR(3)),
        Column("STATUS", String(10)),
        Column("MERCHANT", String(100)),
    )
    return md, customers, transactions


def seed(url: str, start_date: str = "2026-03-01", days: int = 3, customers_n: int = 5000,
         txns_per_day: int = 2000, seed_value: int = 7) -> None:
    rng = random.Random(seed_value)
    engine = create_engine(url)
    md, customers, transactions = build_metadata()
    md.drop_all(engine)
    md.create_all(engine)

    cust_rows = [
        {
            "CUSTOMER_ID": i,
            "FULL_NAME": f"Customer {i:05d}",
            "STATE": rng.choice(STATES),
            "CREDIT_LIMIT": Decimal(rng.randrange(500, 25000)) + Decimal("0.00"),
            "OPENED_DATE": dt.date(2015, 1, 1) + dt.timedelta(days=rng.randrange(4000)),
            "EMAIL": None if rng.random() < 0.03 else f"customer{i:05d}@example.com",
        }
        for i in range(1, customers_n + 1)
    ]
    day0 = dt.date.fromisoformat(start_date)
    txn_rows = []
    for d in range(days):
        day = day0 + dt.timedelta(days=d)
        for j in range(txns_per_day):
            ts = dt.datetime(day.year, day.month, day.day) + dt.timedelta(seconds=rng.randrange(86400))
            txn_rows.append({
                "TXN_ID": f"{day:%Y%m%d}-{j:06d}",
                "CUSTOMER_ID": rng.randrange(1, customers_n + 1),
                "TXN_TS": ts,
                "TXN_DATE": day,
                "AMOUNT": (Decimal(rng.randrange(100, 500000)) / 100).quantize(Decimal("0.01")),
                "CURRENCY": "USD",
                "STATUS": "DECLINED" if rng.random() < 0.02 else "POSTED",
                "MERCHANT": rng.choice(MERCHANTS),
            })

    with engine.begin() as conn:
        conn.execute(insert(customers), cust_rows)
        conn.execute(insert(transactions), txn_rows)
    print(f"seeded {len(cust_rows)} customers and {len(txn_rows)} transactions "
          f"({days} days from {start_date}) into {engine.url.render_as_string(hide_password=True)}")


def apply_source_changes(url: str, run_date: str, seed_value: int = 11) -> None:
    """Simulate a day of legacy activity: updates, deletes and inserts, to test MERGE."""
    rng = random.Random(seed_value)
    engine = create_engine(url)
    _, customers, transactions = build_metadata()
    day = dt.date.fromisoformat(run_date)
    with engine.begin() as conn:
        conn.execute(customers.update().where(customers.c.CUSTOMER_ID <= 50)
                     .values(CREDIT_LIMIT=customers.c.CREDIT_LIMIT + 1000))
        conn.execute(customers.delete().where(customers.c.CUSTOMER_ID.between(51, 60)))
        conn.execute(transactions.update()
                     .where(transactions.c.TXN_DATE == day, transactions.c.TXN_ID.like("%-00000%"))
                     .values(STATUS="REVERSED"))
        conn.execute(insert(transactions), [{
            "TXN_ID": f"{day:%Y%m%d}-L{j:05d}",
            "CUSTOMER_ID": rng.randrange(61, 5000),
            "TXN_TS": dt.datetime(day.year, day.month, day.day, 23, 59, 0),
            "TXN_DATE": day,
            "AMOUNT": Decimal("19.99"),
            "CURRENCY": "USD",
            "STATUS": "POSTED",
            "MERCHANT": "LATE ARRIVAL",
        } for j in range(25)])
    print(f"applied source changes for {run_date}: 50 updated and 10 deleted customers, "
          f"reversed and late transactions")
