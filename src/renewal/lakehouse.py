"""
lakehouse.py -- reading and writing Delta tables in the three medallion layers, the same way everywhere.

A table is named by its logical name "<layer>.<key>" (declared in config/tables.yaml). How it is addressed depends on
storage.access in the environment file:

  local    <local_root>/<lakehouse>/Tables/<schema>/<table>                      (Delta folder on disk)
  catalog  `<workspace>`.`<lakehouse>`.`<schema>`.`<table>`                      (Fabric Spark catalog; workspace
           optional; schema dropped when use_schemas is false)
  path     abfss://<workspace>@<onelake_host>/<lakehouse>.Lakehouse/Tables/<schema>/<table>   (OneLake path)

Writes are full overwrites with schema overwrite (every step is idempotent: re-running it replaces its outputs), except
the ops tables, which are appended. pandas results are converted with an explicit schema so all-null columns, booleans
and dates never depend on type inference.
"""
from __future__ import annotations

import datetime as dt
import logging
import os
from dataclasses import dataclass

import numpy as np
import pandas as pd

from renewal.config import Config, ConfigError
from renewal.utils import PATIENT_COLUMNS

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class TableRef:
    logical: str
    layer: str
    key: str
    name: str
    internal: bool
    identifier: str | None      # catalog name (catalog access)
    path: str | None            # Delta path (local / path access)


class Lakehouse:
    def __init__(self, spark, cfg: Config):
        self.spark = spark
        self.cfg = cfg
        st = cfg.storage
        self.access = st["access"]
        self.schema = st.get("schema") or "dbo"
        self.use_schemas = bool(st.get("use_schemas", True))
        self.workspace = st.get("workspace") or ""
        self.lakehouses = st["lakehouses"]
        self.local_root = os.path.abspath(st.get("local_root", ".lakehouse"))
        self.onelake_host = st.get("onelake_host", "onelake.dfs.fabric.microsoft.com")

    # ------------------------------------------------------------------ addressing
    def ref(self, logical: str) -> TableRef:
        try:
            layer, key = logical.split(".", 1)
            spec = self.cfg.tables[layer][key]
        except (ValueError, KeyError) as e:
            raise ConfigError(f"table {logical!r} is not declared in config/tables.yaml") from e
        name = spec["name"]
        lh = self.lakehouses[layer]
        ident = path = None
        if self.access == "local":
            path = os.path.join(self.local_root, lh, "Tables", self.schema if self.use_schemas else "", name)
        elif self.access == "catalog":
            parts = ([self.workspace] if self.workspace else []) + [lh] + ([self.schema] if self.use_schemas else [])
            ident = ".".join(f"`{p}`" for p in parts + [name])
        else:
            if not self.workspace:
                raise ConfigError("storage.access=path needs storage.workspace (name or id)")
            sub = f"{self.schema}/{name}" if self.use_schemas else name
            path = f"abfss://{self.workspace}@{self.onelake_host}/{lh}.Lakehouse/Tables/{sub}"
        return TableRef(logical, layer, key, name, bool(spec.get("internal", False)), ident, path)

    def source_identifier(self, logical_source: str) -> tuple[str, dict]:
        """input.mode=source: physical table and column map of a bronze input (environment file `sources:`)."""
        src = self.cfg.pipeline.get("sources", {}).get(logical_source)
        if not src:
            raise ConfigError(f"no `sources.{logical_source}` entry in environments/{self.cfg.env}.yaml")
        return src["table"], src.get("columns", {}) or {}

    # ------------------------------------------------------------------ read / write
    def read(self, logical: str):
        r = self.ref(logical)
        if r.identifier:
            return self.spark.read.table(r.identifier)
        return self.spark.read.format("delta").load(r.path)

    def read_pandas(self, logical: str, columns: list[str] | None = None) -> pd.DataFrame:
        df = self.read(logical)
        if columns:
            df = df.select(*columns)
        return df.toPandas()

    def exists(self, logical: str) -> bool:
        r = self.ref(logical)
        try:
            if r.identifier:
                return bool(self.spark.catalog.tableExists(r.identifier.replace("`", "")))
            from delta.tables import DeltaTable  # available in Fabric and with delta-spark locally
            return DeltaTable.isDeltaTable(self.spark, r.path)
        except Exception:  # noqa: BLE001
            return False

    def write(self, df, logical: str, mode: str = "overwrite", stamp: dict | None = None) -> int:
        """Writes a Spark DataFrame. Returns the row count written."""
        from pyspark.sql import functions as F
        r = self.ref(logical)
        if not r.internal:          # GR-03: only tables declared internal may hold patient-level columns
            bad = PATIENT_COLUMNS & set(df.columns)
            if bad:
                raise ValueError(f"{logical}: not declared internal in tables.yaml, so it must not hold "
                                 f"patient-level columns {sorted(bad)}")
        for k, v in (stamp or {}).items():
            if k not in df.columns:
                df = df.withColumn(k, F.lit(v))
        w = df.write.format("delta").mode(mode)
        w = w.option("overwriteSchema", "true") if mode == "overwrite" else w.option("mergeSchema", "true")
        if r.identifier:
            w.saveAsTable(r.identifier)
        else:
            w.save(r.path)
        n = self.read(logical).count() if mode == "overwrite" else df.count()
        log.info("wrote %s rows -> %s", n, logical)
        return n

    def write_pandas(self, pdf: pd.DataFrame, logical: str, mode: str = "overwrite", stamp: dict | None = None) -> int:
        return self.write(to_spark(self.spark, pdf), logical, mode=mode, stamp=stamp)


# ---------------------------------------------------------------------------------------------- pandas -> Spark
def _spark_type(series: pd.Series):
    from pyspark.sql import types as T
    s = series.dropna()
    kind = series.dtype.kind
    if kind == "b" or (len(s) and all(isinstance(x, (bool, np.bool_)) for x in s)):
        return T.BooleanType()
    if kind in "iu":
        return T.LongType()
    if kind == "f":
        return T.DoubleType()
    if kind == "M":
        return T.TimestampType()
    if len(s) and all(isinstance(x, (int, np.integer)) and not isinstance(x, (bool, np.bool_)) for x in s):
        return T.LongType()
    if len(s) and all(isinstance(x, (int, float, np.integer, np.floating)) and not isinstance(x, (bool, np.bool_))
                      for x in s):
        return T.DoubleType()
    return T.StringType()


def _cell(v, t):
    from pyspark.sql import types as T
    if v is None or (isinstance(v, float) and np.isnan(v)) or v is pd.NaT:
        return None
    if isinstance(t, T.BooleanType):
        return bool(v)
    if isinstance(t, T.LongType):
        return int(v)
    if isinstance(t, T.DoubleType):
        return float(v)
    if isinstance(t, T.TimestampType):
        return pd.Timestamp(v).to_pydatetime()
    if isinstance(v, (pd.Period, dt.date, pd.Timestamp)):
        return str(v)
    return str(v)


def to_spark(spark, pdf: pd.DataFrame):
    """pandas -> Spark with an explicit schema (no inference surprises on empty / all-null / mixed columns)."""
    from pyspark.sql import types as T
    pdf = pdf.reset_index(drop=True)
    types = {c: _spark_type(pdf[c]) for c in pdf.columns}
    schema = T.StructType([T.StructField(str(c), types[c], True) for c in pdf.columns])
    rows = [tuple(_cell(v, types[c]) for c, v in zip(pdf.columns, rec)) for rec in pdf.itertuples(index=False)]
    return spark.createDataFrame(rows, schema=schema)
