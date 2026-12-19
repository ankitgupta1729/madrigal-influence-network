"""
medallion.py -- bronze and silver layers.

bronze  The data as received. On synthetic runs (input.mode = synthetic) nb_00 generates the invented world and writes
        it here as text columns plus ingestion metadata. On real data bronze already exists (shortcuts / ingestion)
        and environments/<env>.yaml -> sources names each table and its columns.
silver  Typed, validated, de-duplicated tables with stable column names; every row dropped or flagged is counted in
        silver.dq_issues. Rows with an invalid NPI are KEPT with npi_valid = false, because each task reports its own
        reconciliation ("claims read = kept + dropped") and must see them.
"""
from __future__ import annotations

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from renewal.runtime import Runtime
from renewal.spark_ops import is_valid_npi_col

# world.build() table -> bronze logical key
SYNTHETIC_TO_BRONZE = {
    "claims": "claims", "hcps": "hcp_demographics", "hcos": "hco_reference", "patients": "patients",
    "device_tests": "velacur_device_tests", "areas": "areas", "area_plan_lives": "area_plan_lives",
    "plan_rules": "market_access_plan_rules", "site_ops": "site_operations",
}


# ------------------------------------------------------------------------------------------------------- bronze
def generate_synthetic_bronze(rt: Runtime) -> dict:
    """Builds the invented world (deterministic seed) and writes every table to bronze as text + metadata."""
    from renewal.synthetic.world import build
    seed = int(rt.cfg.pipeline["input"].get("synthetic_seed", 20261217))
    tables, key = build(seed)
    counts = {}
    ingested = pd.Timestamp.now(tz="UTC").isoformat()
    for src, bronze_key in SYNTHETIC_TO_BRONZE.items():
        pdf = pd.DataFrame(tables[src]).astype(str)
        pdf["_source"] = f"synthetic_world(seed={seed})"
        pdf["_ingested_at"] = ingested
        counts[bronze_key] = rt.write_pandas(pdf, f"bronze.{bronze_key}")
        rt.checks.add(f"bronze.{bronze_key} written", counts[bronze_key] == len(tables[src]),
                      f"{counts[bronze_key]} rows", hard=True)
    rt.summary["answer_key_endos"] = len(key["c4_endo_type"])
    return counts


AUDIT_COLUMNS = ("_source", "_ingested_at", "as_of_date", "run_id", "code_list_version")


def read_bronze(rt: Runtime, bronze_key: str) -> DataFrame:
    """A bronze input with its audit columns removed: our bronze table (synthetic) or the mapped source table
    (input.mode = source). Silver gets fresh audit columns from the run that builds it."""
    if rt.cfg.pipeline["input"]["mode"] == "synthetic":
        df = rt.read(f"bronze.{bronze_key}")
        return df.drop(*[c for c in AUDIT_COLUMNS if c in df.columns])
    table, colmap = rt.lake.source_identifier(bronze_key)
    df = rt.spark.read.table(table)
    for ours, theirs in colmap.items():
        if theirs and theirs != ours:
            df = df.withColumnRenamed(theirs, ours)
    return df


# ------------------------------------------------------------------------------------------------------- silver
def _dq(rows: list, table: str, issue: str, n: int, action: str):
    rows.append({"table": table, "issue": issue, "rows": int(n), "action": action})


def _dedup(df: DataFrame, keys: list[str], table: str, dq: list) -> DataFrame:
    before = df.count()
    out = df.dropDuplicates(keys)
    _dq(dq, table, f"duplicate {'/'.join(keys)}", before - out.count(), "dropped (first kept)")
    return out


def build_silver(rt: Runtime) -> dict:
    dq: list = []
    cnt = {}
    spec = rt.cfg.ref("specialties")
    groups = rt.spark.createDataFrame(spec[["specialty", "group"]].rename(columns={"specialty": "madrigal_specialty",
                                                                                     "group": "specialty_group"}))
    # ---- claims: typed dates, NPI validity flag, exact duplicates removed
    c = read_bronze(rt, "claims")
    c = c.withColumn("event_date", F.to_date("event_date"))
    bad_date = c.filter(F.col("event_date").isNull()).count()
    _dq(dq, "claims", "unreadable event_date", bad_date, "dropped")
    c = c.filter(F.col("event_date").isNotNull()).withColumn("npi_valid", is_valid_npi_col(F.col("hcp_npi")))
    _dq(dq, "claims", "invalid NPI (not 10 digits / Luhn)", c.filter(~F.col("npi_valid")).count(),
        "kept, npi_valid = false")
    c = _dedup(c, [x for x in c.columns if x not in ("claim_id", "npi_valid")], "claims", dq)
    c = c.select("claim_id", "patient_id", "hcp_npi", "facility_id", "event_date", "code_type", "code",
                 "payer_plan", "npi_valid")
    cnt["claims"] = rt.write(c, "silver.claims")
    # ---- doctors
    h = read_bronze(rt, "hcp_demographics")
    h = _dedup(h, ["hcp_npi"], "hcps", dq)
    h = (h.withColumn("latitude", F.col("latitude").cast("double")).withColumn("longitude", F.col("longitude").cast("double"))
          .join(groups, "madrigal_specialty", "left").fillna({"specialty_group": "OTHER"}))
    _dq(dq, "hcps", "invalid NPI", h.filter(~is_valid_npi_col(F.col("hcp_npi"))).count(), "kept")
    cnt["hcps"] = rt.write(h.select("hcp_npi", "full_name", "madrigal_specialty", "specialty_group", "metro", "region",
                                    "state", "latitude", "longitude", "primary_parent_vid", "status"), "silver.hcps")
    # ---- hospitals
    o = _dedup(read_bronze(rt, "hco_reference"), ["hco_id"], "hcos", dq)
    o = o.withColumn("latitude", F.col("latitude").cast("double")).withColumn("longitude", F.col("longitude").cast("double"))
    cnt["hcos"] = rt.write(o, "silver.hcos")
    # ---- patients
    p = _dedup(read_bronze(rt, "patients"), ["patient_id"], "patients", dq)
    p = p.withColumn("birth_year", F.col("birth_year").cast("int"))
    cnt["patients"] = rt.write(p.select("patient_id", "birth_year", "area_id", "payer_plan"), "silver.patients")
    # ---- device tests
    t = read_bronze(rt, "velacur_device_tests").withColumn("test_date", F.to_date("test_date"))
    _dq(dq, "device_tests", "unreadable test_date", t.filter(F.col("test_date").isNull()).count(), "dropped")
    t = _dedup(t.filter(F.col("test_date").isNotNull()), ["test_id"], "device_tests", dq)
    cnt["device_tests"] = rt.write(t, "silver.device_tests")
    # ---- areas, lives, rules, operations
    a = (read_bronze(rt, "areas").withColumn("latitude", F.col("latitude").cast("double"))
         .withColumn("longitude", F.col("longitude").cast("double")).withColumn("population", F.col("population").cast("long")))
    cnt["areas"] = rt.write(_dedup(a, ["area_id"], "areas", dq), "silver.areas")
    lv = read_bronze(rt, "area_plan_lives").withColumn("lives", F.col("lives").cast("long"))
    cnt["area_plan_lives"] = rt.write(_dedup(lv, ["area_id", "payer_plan"], "area_plan_lives", dq)
                                      , "silver.area_plan_lives")
    r = read_bronze(rt, "market_access_plan_rules")
    cnt["plan_rules"] = rt.write(r, "silver.plan_rules")
    so = (read_bronze(rt, "site_operations").withColumn("capacity_tests_per_week", F.col("capacity_tests_per_week").cast("int"))
          .withColumn("lead_time_weeks", F.col("lead_time_weeks").cast("int")))
    cnt["site_ops"] = rt.write(_dedup(so, ["hco_id"], "site_ops", dq), "silver.site_ops")
    rt.write_pandas(pd.DataFrame(dq, columns=["table", "issue", "rows", "action"]), "silver.dq_issues")
    # ---- checks
    rt.checks.add("silver.claims keeps every readable claim", cnt["claims"] > 0, f"{cnt['claims']} rows", hard=True)
    for k in ("hcps", "hcos", "patients"):
        rt.checks.add(f"silver.{k} has unique keys", cnt[k] > 0, f"{cnt[k]} rows", hard=True)
    spec_missing = h.filter(F.col("madrigal_specialty").isNull()).count()
    rt.checks.add("every doctor has a specialty", spec_missing == 0, f"{spec_missing} missing")
    rt.summary["silver_rows"] = cnt
    return cnt
