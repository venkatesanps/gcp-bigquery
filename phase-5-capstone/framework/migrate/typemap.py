"""Map source column types to BigQuery types.

Migration gotchas encoded here (each one is a classic Oracle-to-cloud bug):
- Oracle DATE carries a time of day. Map it to DATETIME, not DATE, or you silently
  drop the time. SQLAlchemy reports Oracle DATE as DATE, so the reflected
  dialect name is checked.
- NUMBER(p,s) with s > 9 or p - s > 29 does not fit BigQuery NUMERIC -> BIGNUMERIC.
- NUMBER with no precision (Oracle) can hold anything -> BIGNUMERIC unless overridden.
- Integer types -> INT64. Floats -> FLOAT64 (never for money).
"""

from __future__ import annotations

import sqlalchemy.types as sat


def bigquery_type(sa_type: sat.TypeEngine, dialect_name: str = "") -> str:
    if isinstance(sa_type, sat.Boolean):
        return "BOOL"
    if isinstance(sa_type, (sat.Integer, sat.BigInteger, sat.SmallInteger)):
        return "INT64"
    if isinstance(sa_type, sat.Float):
        return "FLOAT64"
    if isinstance(sa_type, sat.Numeric):
        precision, scale = sa_type.precision, sa_type.scale
        if precision is None:
            return "BIGNUMERIC"
        scale = scale or 0
        if scale == 0 and precision <= 18:
            return "INT64"
        if scale <= 9 and (precision - scale) <= 29:
            return "NUMERIC"
        return "BIGNUMERIC"
    if isinstance(sa_type, sat.DateTime):
        return "TIMESTAMP" if getattr(sa_type, "timezone", False) else "DATETIME"
    if isinstance(sa_type, sat.Date):
        return "DATETIME" if dialect_name == "oracle" else "DATE"
    if isinstance(sa_type, sat.Time):
        return "TIME"
    if isinstance(sa_type, sat.LargeBinary) or type(sa_type).__name__.upper() in ("BLOB", "RAW", "BYTEA", "BINARY", "VARBINARY"):
        return "BYTES"
    if isinstance(sa_type, sat.JSON):
        return "JSON"
    return "STRING"  # String, Text, Enum, Unicode, CLOB and anything unknown


def bigquery_schema(columns: list[tuple[str, sat.TypeEngine]], dialect_name: str,
                    overrides: dict) -> list[tuple[str, str]]:
    """[(name, sqlalchemy type)] -> [(lowercase name, BigQuery type)] with overrides applied."""
    out = []
    for name, sa_type in columns:
        col = name.lower()
        out.append((col, overrides.get(col, bigquery_type(sa_type, dialect_name))))
    return out
