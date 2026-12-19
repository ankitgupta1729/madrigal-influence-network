"""
M2a -- HCP pathway funnel: where do patients stall between testing and Rezdiffra?

  M2a-01  definitions()            stage code lists (reference/stage_codes.csv), first occurrence, exclusions
  M2a-02  episodes()               one episode per patient (Spark): first date + doctor per stage, same-day rule,
                                   exclusions (codes, age); doctor x month funnel
  M2a-03  (part of episodes())     silver.m2a_stage_table: one row per patient per stage, handed to M3a
  M2a-02  conversion_survival()    conversion on OBSERVED denominators + Wilson intervals; Kaplan-Meier time to next
                                   stage from aggregated (day, events, censored) counts
  M2a-04  maturity_stats()         cohort (maturity) curves by phase-1 PageRank group; log-rank and chi-square /
                                   Fisher comparisons; bootstrap bands

Guardrails: internal proof of concept -- no doctor performance labels, associations only, small cells suppressed.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from renewal.runtime import Runtime
from renewal.spark_ops import code_match, date_str
from renewal.stats import bootstrap_ci, kaplan_meier_counts, logrank_counts, two_by_two, wilson_ci


def suppress_col(c: str, k: int):
    return F.when((F.col(c) > 0) & (F.col(c) < k), F.lit(f"<{k}")).otherwise(F.col(c).cast("string"))


# ============================================================================================ M2a-01 definitions
def definitions(rt: Runtime) -> pd.DataFrame:
    m = rt.cfg.task("m2a")
    names = m["stage_names"]
    sc = rt.cfg.ref("stage_codes")
    rule = ("first occurrence per patient; same-day ties: specialty rank (reference/specialties.csv), then lowest NPI")
    rows = [dict(stage=r.stage, stage_name=names[r.stage], code_type=r.code_type, code=r.code,
                 description=r.description, rule=rule) for r in sc.itertuples()]
    for r in rt.cfg.ref("exclusion_codes").itertuples():
        rows.append(dict(stage="EXCLUDE", stage_name="exclusion", code_type=r.code_type, code=r.code,
                         description=r.description, rule="patient removed if the code appears at any time"))
    rows.append(dict(stage="EXCLUDE", stage_name="exclusion", code_type="AGE", code=f"<{m['min_age']}",
                     description="under-age patients", rule="removed if younger than this at the first stage event"))
    pack = pd.DataFrame(rows).assign(version=m["code_list_version"])
    rt.checks.add("every stage in stage_order has at least one code", set(m["stage_order"]) <= set(sc["stage"]),
                  str(sorted(set(sc["stage"]))), hard=True)
    rt.checks.add("no code is both a stage code and an exclusion",
                  not (set(zip(sc["code_type"], sc["code"])) & set(zip(rt.cfg.ref("exclusion_codes")["code_type"],
                                                                         rt.cfg.ref("exclusion_codes")["code"]))))
    rt.write_pandas(pack, "gold.m2a_definition_pack")
    rt.summary["codes"] = len(pack)
    return pack


# ============================================================================================ M2a-02 / 03 episodes
def clean_claims(rt: Runtime) -> tuple[DataFrame, list[dict]]:
    """Claims kept for M2a: valid NPI, a known individual doctor, not after the data end. Every drop is counted."""
    c = rt.read("silver.claims")
    hcps = rt.read("silver.hcps").select("hcp_npi", "madrigal_specialty")
    recon = [{"step": "claims read", "rows": c.count()}]
    steps = [("invalid NPI", ~F.col("npi_valid")), ("NPI is not a known individual doctor", F.col("_known").isNull()),
             ("after the data end date", F.col("event_date") > F.lit(rt.data_end))]
    c = c.join(hcps.withColumn("_known", F.lit(1)), "hcp_npi", "left")
    for why, cond in steps:
        n = c.filter(cond).count()
        recon.append({"step": f"dropped: {why}", "rows": n})
        c = c.filter(~cond)
    kept = c.drop("_known")
    recon.append({"step": "claims kept", "rows": kept.count()})
    return kept, recon


def episodes(rt: Runtime) -> dict:
    m = rt.cfg.task("m2a")
    stages = m["stage_order"]
    codes = rt.cfg.stage_codes()
    claims, recon = clean_claims(rt)
    claims = claims.cache()
    excluded = claims.filter(code_match(rt.cfg.exclusion_codes())).select("patient_id").distinct()
    n_excl_code = excluded.count()
    tagged = None
    for s in stages:
        part = claims.filter(code_match(codes.get(s, {}))).withColumn("stage", F.lit(s))
        tagged = part if tagged is None else tagged.unionByName(part)
    tagged = tagged.join(excluded, "patient_id", "left_anti")
    rank = F.lit(int(m["others_same_day_rank"]))
    for spec, r in rt.cfg.same_day_rank().items():
        rank = F.when(F.col("madrigal_specialty") == spec, F.lit(int(r))).otherwise(rank)
    w = Window.partitionBy("patient_id", "stage").orderBy("event_date", "spec_rank", "hcp_npi")
    first = (tagged.withColumn("spec_rank", rank).withColumn("rn", F.row_number().over(w)).filter("rn = 1")
             .select("patient_id", "stage", "event_date", "hcp_npi"))
    pts = rt.read("silver.patients").select("patient_id", "birth_year")
    first_any = first.groupBy("patient_id").agg(F.min("event_date").alias("first_any"))
    young = (first_any.join(pts, "patient_id")
             .filter(F.year("first_any") - F.col("birth_year") < int(m["min_age"])).select("patient_id"))
    n_young = young.count()
    first = first.join(young, "patient_id", "left_anti").cache()
    ep = first.groupBy("patient_id").pivot("stage", stages).agg(F.first("event_date").alias("date"),
                                                                  F.first("hcp_npi").alias("npi"))
    furthest = F.lit(None).cast("string")
    for s in stages:                                         # last stage (in order) that has a date
        furthest = F.when(F.col(f"{s}_date").isNotNull(), F.lit(s)).otherwise(furthest)
    ep = ep.withColumn("furthest_stage", furthest)
    order = {s: i for i, s in enumerate(stages)}
    order_col = F.lit(None).cast("int")
    for s, i in order.items():
        order_col = F.when(F.col("stage") == s, F.lit(i)).otherwise(order_col)
    st = first.select("patient_id", "stage", F.col("event_date").alias("stage_date"), "hcp_npi").withColumn(
        "stage_order", order_col)
    # doctor x month funnel (counts only)
    k = rt.min_cell
    names = m["stage_names"]
    fun = (st.withColumn("month", F.date_format("stage_date", "yyyy-MM")).groupBy("hcp_npi", "month")
           .pivot("stage", stages).agg(F.countDistinct("patient_id")).fillna(0))
    for s in stages:
        fun = fun.withColumnRenamed(s, names[s])
    for s in stages:
        fun = fun.withColumn(f"{names[s]}_display", suppress_col(names[s], k))
    n_ep = rt.write(ep, "silver.m2a_episodes")
    n_st = rt.write(st, "silver.m2a_stage_table")
    rt.write(fun, "gold.m2a_funnel_hcp_month")
    rt.write_pandas(pd.DataFrame(recon), "gold.m2a_reconciliation")
    # checks
    epc = rt.read("silver.m2a_episodes")
    reached = {s: epc.filter(F.col(f"{s}_date").isNotNull()).count() for s in stages}
    fsum = rt.read("gold.m2a_funnel_hcp_month").agg(*[F.sum(names[s]).alias(s) for s in stages]).collect()[0]
    chk = rt.checks
    chk.add("claims read = kept + dropped", recon[0]["rows"] == recon[-1]["rows"] + sum(r["rows"] for r in recon[1:-1]),
            f"{recon[0]['rows']} rows", hard=True)
    chk.add("one episode row per patient", epc.select("patient_id").distinct().count() == n_ep, hard=True)
    chk.add("one stage row per patient and stage", st.select("patient_id", "stage").distinct().count() == n_st, hard=True)
    for s in stages:
        chk.add(f"funnel total = episodes reaching stage {s}", int(fsum[s] or 0) == reached[s])
    if "R" in stages and "Tx" in stages:
        bad = epc.filter(F.col("R_date").isNotNull() & F.col("Tx_date").isNull()).count()
        chk.add("Rezdiffra patients are a subset of treated patients (BR-02)", bad == 0, f"{bad} exceptions")
    chk.add("no excluded patient (exclusion code or under age) remains in the episodes",
            epc.join(excluded.unionByName(young), "patient_id").count() == 0,
            f"{n_excl_code} by code, {n_young} under age")
    rt.summary.update(patients=n_ep, excluded_by_code=n_excl_code, excluded_under_age=n_young,
                      **{f"reached_{s}": reached[s] for s in stages})
    claims.unpersist()
    return rt.summary


# ============================================================================================ conversion and survival
def conversion_survival(rt: Runtime) -> dict:
    m = rt.cfg.task("m2a")
    ep = rt.read("silver.m2a_episodes").cache()
    end = F.to_date(F.lit(rt.data_end))
    rows = []
    for w in m["conversion_windows_days"]:
        for a, b in m["conversion_pairs"]:
            da, db = F.col(f"{a}_date"), F.col(f"{b}_date")
            within = db.isNotNull() & (db >= da) & (db <= F.date_add(da, int(w)))
            eligible = da.isNotNull() & (da <= F.date_sub(end, int(w)))
            r = ep.agg(F.sum(eligible.cast("int")).alias("n"), F.sum((eligible & within).cast("int")).alias("x"),
                       F.sum(da.isNotNull().cast("int")).alias("nd"),
                       F.sum((da.isNotNull() & within).cast("int")).alias("nn")).collect()[0]
            n, x, nd, nn = (int(r[c] or 0) for c in ("n", "x", "nd", "nn"))
            lo, hi = wilson_ci(x, n)
            rows.append(dict(from_stage=a, to_stage=b, window_days=int(w), observed_patients=n, converted=x,
                             rate=x / n if n else None, ci95_low=lo, ci95_high=hi,
                             naive_rate_all_patients=nn / nd if nd else None))
    conv = pd.DataFrame(rows)
    km_parts = []
    for a, b in m["km_pairs"]:
        da, db = F.col(f"{a}_date"), F.col(f"{b}_date")
        have = da.isNotNull() & ~(db.isNotNull() & (db < da))         # b before a is not a forward step
        sub = ep.filter(have).select(F.datediff(F.coalesce(db, end), da).alias("day"),
                                     db.isNotNull().cast("int").alias("event"))
        counts = (sub.groupBy("day").agg(F.sum("event").alias("events"), F.count("*").alias("n"))
                  .toPandas().assign(censored=lambda d: d["n"] - d["events"]))
        km = kaplan_meier_counts(counts[["day", "events", "censored"]])
        km_parts.append(km.assign(from_stage=a, to_stage=b, patients=int(counts["n"].sum())))
    km = pd.concat(km_parts, ignore_index=True)
    rt.write_pandas(conv, "gold.m2a_conversion")
    rt.write_pandas(km, "gold.m2a_km")
    rt.checks.add("conversion rates between 0 and 1", conv["rate"].dropna().between(0, 1).all())
    rt.checks.add("Wilson interval contains the rate", bool(((conv["ci95_low"] <= conv["rate"] + 1e-12)
                                                             & (conv["rate"] <= conv["ci95_high"] + 1e-12)).all()))
    rt.checks.add("Kaplan-Meier curves never go down", all((g["reached"].diff().dropna() >= -1e-12).all()
                                                          for _, g in km.groupby(["from_stage", "to_stage"])))
    ep.unpersist()
    rt.summary.update(conversion_rows=len(conv), km_rows=len(km))
    return rt.summary


# ============================================================================================ M2a-04 maturity + stats
def _doctor_month_counts(rt: Runtime, ep: DataFrame):
    """Per tester doctor: month 0 (first tested patient) and Rezdiffra starts among THEIR tested patients by month."""
    t = ep.filter(F.col("T_date").isNotNull())
    m0 = (t.groupBy(F.col("T_npi").alias("hcp_npi")).agg(F.min(F.date_format("T_date", "yyyy-MM")).alias("month0"))
          .toPandas())
    r = (t.filter(F.col("R_date").isNotNull()).groupBy(F.col("T_npi").alias("hcp_npi"),
                                                        F.date_format("R_date", "yyyy-MM").alias("r_month"))
         .agg(F.count("*").alias("starts")).toPandas())
    return m0, r


def maturity_stats(rt: Runtime) -> dict:
    m = rt.cfg.task("m2a")
    g = int(m["maturity_groups"])
    ep = rt.read("silver.m2a_episodes").cache()
    m0, r = _doctor_month_counts(rt, ep)
    pr = rt.read_pandas("gold.phase1_influence", ["hcp_npi", "pagerank"]).set_index("hcp_npi")["pagerank"]
    docs = m0.copy()
    docs["month0"] = pd.PeriodIndex(docs["month0"], freq="M")
    docs["pagerank"] = docs["hcp_npi"].map(pr).fillna(0.0)
    docs = docs.sort_values("hcp_npi").reset_index(drop=True)
    docs["group"] = pd.qcut(docs["pagerank"].rank(method="first", ascending=False), g,
                            labels=range(1, g + 1)).astype(int)
    end_m = pd.Period(rt.data_end, "M")
    r = r.merge(docs[["hcp_npi", "month0"]], on="hcp_npi")
    r["since"] = (pd.PeriodIndex(r["r_month"], freq="M") - pd.PeriodIndex(r["month0"], freq="M")).map(lambda x: x.n)

    def cum_at(doctors, month):
        c = r[r["hcp_npi"].isin(doctors) & (r["since"] <= month)].groupby("hcp_npi")["starts"].sum()
        return pd.Series(doctors).map(c).fillna(0).astype(float).to_numpy()

    rows = []
    for mm in range(int(m["maturity_months"]) + 1):
        for grp in range(1, g + 1):
            seen = docs[(docs["group"] == grp) & docs["month0"].map(lambda p, mm=mm: (p + mm) <= end_m)]
            if seen.empty:
                continue
            rows.append(dict(group=grp, months_since_first_test=mm, doctors_observed=len(seen),
                             mean_cum_rezdiffra=float(cum_at(seen["hcp_npi"].tolist(), mm).mean())))
    mat = pd.DataFrame(rows)
    bands = []
    for grp in range(1, g + 1):
        for mm in m["band_months"]:
            seen = docs[(docs["group"] == grp) & docs["month0"].map(lambda p, mm=mm: (p + mm) <= end_m)]
            vals = cum_at(seen["hcp_npi"].tolist(), mm) if len(seen) else np.array([])
            lo, hi = bootstrap_ci(vals, n_boot=int(m["bootstrap_runs"]), seed=int(m["bootstrap_seed"]))
            bands.append(dict(group=grp, month=int(mm), doctors=len(vals), mean=float(vals.mean()) if len(vals) else None,
                              ci95_low=lo, ci95_high=hi))
    # ---- statistical comparisons: most central group (1) vs the rest
    grp_sdf = rt.spark.createDataFrame(docs[["hcp_npi", "group"]].rename(columns={"hcp_npi": "T_npi"}))
    end = F.to_date(F.lit(rt.data_end))
    t = (ep.filter(F.col("T_date").isNotNull()).join(grp_sdf, "T_npi", "left")
         .filter(~(F.col("R_date").isNotNull() & (F.col("R_date") < F.col("T_date"))))
         .withColumn("grp", F.when(F.col("group") == 1, 1).otherwise(2))
         .withColumn("event", F.col("R_date").isNotNull().cast("int"))
         .withColumn("day", F.datediff(F.coalesce(F.col("R_date"), end), F.col("T_date"))))
    counts = (t.groupBy("grp", "day").agg(F.sum("event").alias("events"), F.count("*").alias("n")).toPandas()
              .assign(censored=lambda d: d["n"] - d["events"]).rename(columns={"grp": "group"}))
    lr = logrank_counts(counts[["group", "day", "events", "censored"]])
    n1, n2 = int(counts.loc[counts.group == 1, "n"].sum()), int(counts.loc[counts.group == 2, "n"].sum())
    W = int(m["group_test_window_days"])
    obs = F.col("T_date") <= F.date_sub(end, W)
    conv = F.col("R_date").isNotNull() & (F.col("R_date") <= F.date_add(F.col("T_date"), W))
    agg = t.filter(obs).groupBy("grp").agg(F.sum(conv.cast("int")).alias("x"), F.count("*").alias("n")).toPandas()
    get = lambda gg, c: int(agg.loc[agg.grp == gg, c].sum())  # noqa: E731
    a_, b_ = get(1, "x"), get(1, "n") - get(1, "x")
    c_, d_ = get(2, "x"), get(2, "n") - get(2, "x")
    tb = two_by_two(a_, b_, c_, d_)
    tests = pd.DataFrame([
        dict(test="log-rank", question="Is time from test to Rezdiffra different for patients of the most central "
             "doctors (PageRank group 1)?", group_1=n1, rest=n2, statistic=lr["chi2"], p_value=lr["p_value"],
             note=f"observed - expected events in group 1 = {lr['observed_minus_expected']:.1f}"),
        dict(test=tb["test"], question=f"Is the {W}-day Rezdiffra share different for group 1?", group_1=a_ + b_,
             rest=c_ + d_, statistic=tb.get("statistic", np.nan), p_value=tb["p_value"],
             note=f"group 1 {a_}/{a_ + b_}, rest {c_}/{c_ + d_}, odds ratio {tb['odds_ratio']:.2f}")])
    docs_out = docs.assign(month0=docs["month0"].astype(str))
    rt.write_pandas(mat, "gold.m2a_maturity")
    rt.write_pandas(pd.DataFrame(bands), "gold.m2a_maturity_bands")
    rt.write_pandas(docs_out, "gold.m2a_maturity_doctors")
    rt.write_pandas(tests, "gold.m2a_stat_tests")
    rt.checks.add("every tester doctor has a PageRank group", docs["group"].between(1, g).all(), f"{len(docs)} doctors")
    rt.checks.add("doctors observed never increase with months since first test (right-censoring)",
                  all((gg.sort_values("months_since_first_test")["doctors_observed"].diff().dropna() <= 0).all()
                      for _, gg in mat.groupby("group")))
    rt.checks.add("p-values between 0 and 1", tests["p_value"].dropna().between(0, 1).all())
    ep.unpersist()
    rt.summary.update(doctors=len(docs), logrank_p=lr["p_value"])
    return rt.summary


__all__ = ["definitions", "episodes", "conversion_survival", "maturity_stats", "date_str"]
