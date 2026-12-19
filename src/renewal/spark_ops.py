"""
spark_ops.py -- PySpark building blocks shared by the tasks (column expressions, no Python UDFs, so they run inside
the JVM at full speed on billions of rows).
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def is_valid_npi_col(c: Column) -> Column:
    """NPI check as a Spark expression: 10 digits, starts with 1 or 2, Luhn check digit with the 80840 prefix.
    Same rule as renewal.utils.is_valid_npi (tests prove they agree on every id)."""
    digits = [F.substring(c, i, 1).cast("int") for i in range(1, 10)]
    seq = [F.lit(8), F.lit(0), F.lit(8), F.lit(4), F.lit(0)] + digits          # 14 values, left to right

    def dbl(x):
        return F.when(x * 2 > 9, x * 2 - 9).otherwise(x * 2)
    total = F.lit(0)
    for i, x in enumerate(reversed(seq)):
        total = total + (dbl(x) if i % 2 == 0 else x)
    check = (F.lit(10) - total % 10) % 10
    ok = c.rlike("^[12][0-9]{9}$") & (check == F.substring(c, 10, 1).cast("int"))
    return F.coalesce(ok, F.lit(False))


def date_str(c: str | Column) -> Column:
    """DATE -> 'YYYY-MM-DD' (pandas-side code compares ISO date strings)."""
    col = F.col(c) if isinstance(c, str) else c
    return F.date_format(col, "yyyy-MM-dd")


def to_pandas_dates(df: DataFrame, date_cols: list[str]):
    """Spark -> pandas with the given DATE columns as ISO strings (None stays None)."""
    for c in date_cols:
        if c in df.columns:
            df = df.withColumn(c, date_str(c))
    return df.toPandas()


def code_match(code_lists: dict[str, list[str]], type_col: str = "code_type", code_col: str = "code") -> Column:
    """True when (code_type, code) is in {code_type: [codes]}."""
    cond = F.lit(False)
    for ctype, codes in code_lists.items():
        cond = cond | ((F.col(type_col) == ctype) & F.col(code_col).isin(list(codes)))
    return cond
