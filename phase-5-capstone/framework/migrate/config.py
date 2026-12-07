"""Load and validate the YAML that drives the framework.

One YAML file describes the source connection, the landing zone, the BigQuery
targets and every table. Adding a table is a config change, not a code change.
${VAR} references are replaced from environment variables.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from typing import Optional

import yaml

_ENV_REF = re.compile(r"\$\{([A-Z0-9_]+)\}")


def _expand_env(value):
    """Replace ${NAME} in string values (after YAML parsing, so comments are untouched)."""
    if isinstance(value, dict):
        return {k: _expand_env(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_expand_env(v) for v in value]
    if not isinstance(value, str):
        return value

    def repl(match: re.Match) -> str:
        name = match.group(1)
        if name not in os.environ:
            raise KeyError(f"environment variable {name} is referenced in the config but not set")
        return os.environ[name]

    return _ENV_REF.sub(repl, value)


@dataclass(frozen=True)
class ReconSpec:
    sum_columns: tuple[str, ...] = ()
    null_check_columns: tuple[str, ...] = ()
    tolerance: float = 0.01  # absolute tolerance for sums (currency rounding)


@dataclass(frozen=True)
class TableSpec:
    name: str                       # target table name in BigQuery
    source_table: str               # table name in the legacy database
    primary_key: tuple[str, ...]
    mode: str = "full"              # full | incremental
    watermark_column: Optional[str] = None   # incremental: the DATE column selecting a day
    partition_column: Optional[str] = None   # BigQuery partition column (DATE or TIMESTAMP)
    clustering: tuple[str, ...] = ()
    type_overrides: dict = field(default_factory=dict)   # column -> BigQuery type
    recon: ReconSpec = ReconSpec()

    def validate(self) -> None:
        if self.mode not in ("full", "incremental"):
            raise ValueError(f"{self.name}: mode must be full or incremental")
        if not self.primary_key:
            raise ValueError(f"{self.name}: primary_key is required (MERGE needs a key)")
        if self.mode == "incremental" and not self.watermark_column:
            raise ValueError(f"{self.name}: incremental tables need watermark_column")
        if len(self.clustering) > 4:
            raise ValueError(f"{self.name}: BigQuery allows at most 4 clustering columns")


@dataclass(frozen=True)
class Config:
    project: str
    source_url: str
    landing_uri: str
    location: str
    raw_dataset: str
    curated_dataset: str
    audit_dataset: str
    tables: tuple[TableSpec, ...]

    def table(self, name: str) -> TableSpec:
        for t in self.tables:
            if t.name == name:
                return t
        raise KeyError(f"no table named {name!r} in config; known: {[t.name for t in self.tables]}")


def load_config(path: str) -> Config:
    with open(path, encoding="utf-8") as fh:
        raw = _expand_env(yaml.safe_load(fh))

    tables = []
    for t in raw["tables"]:
        recon = t.get("recon", {}) or {}
        spec = TableSpec(
            name=t["name"],
            source_table=t.get("source_table", t["name"]),
            primary_key=tuple(t["primary_key"]),
            mode=t.get("mode", "full"),
            watermark_column=t.get("watermark_column"),
            partition_column=t.get("partition_column"),
            clustering=tuple(t.get("clustering", [])),
            type_overrides=dict(t.get("type_overrides", {})),
            recon=ReconSpec(
                sum_columns=tuple(recon.get("sum_columns", [])),
                null_check_columns=tuple(recon.get("null_check_columns", [])),
                tolerance=float(recon.get("tolerance", 0.01)),
            ),
        )
        spec.validate()
        tables.append(spec)

    target = raw["target"]
    return Config(
        project=raw["project"],
        source_url=raw["source"]["url"],
        landing_uri=raw["landing"]["uri"].rstrip("/"),
        location=target.get("location", "US"),
        raw_dataset=target["raw_dataset"],
        curated_dataset=target["curated_dataset"],
        audit_dataset=target["audit_dataset"],
        tables=tuple(tables),
    )
