"""
C2 -- Velacur testing network: where is testing happening, and does it lead to treatment?

  C2-01.1 profile_capture()  tag device tests by type (reference/test_types.csv); unknown types flagged, never dropped
  C2-01   (same)             entity resolution of device-feed site text -> HCO (normalise, exact address, fuzzy score)
  C2-01.2 (same)             capture rate = claims-visible elastography tests / device tests, by site x month
  C2-02   conversion()       diagnoses and Rezdiffra starts at LINKED doctors within 90 / 180 days of the tests;
                             only months with the full window; exact Poisson intervals ("per 100 tests")
  C2-03   adoption()         new vs repeat testers; testers' centrality (Mann-Whitney U); peer exposure (Spark) and a
                             chi-square / Fisher comparison of starting to test
  C2-04   handover_c3()      site x month table and device tests by patient area for C3

Guardrails: aggregated only; no patient-level device-to-claims linkage until tokenization is approved.
"""
from __future__ import annotations

import re

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from renewal.runtime import Runtime
from renewal.spark_ops import code_match
from renewal.stats import mann_whitney, poisson_ci, token_set_ratio, two_by_two, wilson_ci


# ============================================================================================ helpers
def normalise(text: str, abbreviations: dict[str, str]) -> str:
    """lower-case, join split initials ("G.I." -> "gi"), drop punctuation, expand abbreviations."""
    t = str(text).lower()
    t = re.sub(r"\b([a-z])\.(?=[a-z]\.)", r"\1", t)
    t = re.sub(r"[^a-z0-9 ]", " ", t)
    return " ".join(abbreviations.get(w, w) for w in t.split())


def resolve_sites(sites: pd.DataFrame, hcos: pd.DataFrame, sm: dict, abbreviations: dict) -> pd.DataFrame:
    """Match each distinct (device, site_name, site_address) to the best HCO.
    exact normalised address + name score >= min_name_score_for_exact_address -> match; combined score >= threshold
    -> fuzzy match; within review_band below -> review (borderline); else review (no match)."""
    ref = hcos.assign(n_name=hcos["hco_name"].map(lambda x: normalise(x, abbreviations)),
                      n_addr=hcos["address"].map(lambda x: normalise(x, abbreviations)))
    aw = float(sm["address_weight"])
    rows = []
    for s in sites.sort_values("device_id").itertuples():
        nn, na = normalise(s.site_name, abbreviations), normalise(s.site_address, abbreviations)
        best = None
        for h in ref.itertuples():
            name_sc = token_set_ratio(nn, h.n_name)
            addr_sc = token_set_ratio(na, h.n_addr)
            score = aw * addr_sc + (1 - aw) * name_sc
            if best is None or score > best[0]:
                best = (score, h.hco_id, name_sc, addr_sc, na == h.n_addr)
        score, hid, name_sc, addr_sc, exact = best
        if exact and name_sc >= sm["min_name_score_for_exact_address"]:
            method, hco = "exact address + similar name", hid
        elif score >= sm["threshold"]:
            method, hco = "fuzzy", hid
        elif score >= sm["threshold"] - sm["review_band"]:
            method, hco = "review (borderline)", ""
        else:
            method, hco = "review (no match)", ""
        rows.append(dict(device_id=s.device_id, site_name=s.site_name, site_address=s.site_address,
                         normalised=f"{nn} | {na}", best_hco=hid, name_score=round(name_sc, 1),
                         address_score=round(addr_sc, 1), combined=round(score, 1), method=method, hco_id=hco))
    return pd.DataFrame(rows)


def tagged_tests(rt: Runtime) -> DataFrame:
    c = rt.cfg.task("c2")
    types = rt.spark.createDataFrame(rt.cfg.ref("test_types").rename(columns={"category": "_cat"}))
    t = (rt.read("silver.device_tests").filter(F.col("test_date") <= F.lit(rt.data_end))
         .join(types, "test_type", "left")
         .withColumn("category", F.coalesce(F.col("_cat"), F.lit(c["unknown_category"]))).drop("_cat")
         .withColumn("month", F.date_format("test_date", "yyyy-MM")))
    return t


# ============================================================================================ C2-01
def profile_capture(rt: Runtime) -> dict:
    c = rt.cfg.task("c2")
    tests = tagged_tests(rt).cache()
    n_tests = tests.count()
    profile = tests.groupBy("category", "test_type", "device_id", "month").agg(F.count("*").alias("tests"))
    sites_pd = tests.select("device_id", "site_name", "site_address").distinct().toPandas()
    hcos = rt.read_pandas("silver.hcos", ["hco_id", "hco_name", "address"])
    res = resolve_sites(sites_pd, hcos, c["site_match"], rt.cfg.abbreviations())
    sites = rt.spark.createDataFrame(res[["device_id", "hco_id"]])
    dev = (tests.filter(F.col("category") == c["nit_category"]).join(sites, "device_id")
           .groupBy("device_id", "hco_id", "month").agg(F.count("*").alias("device_tests")))
    claims = (rt.read("silver.claims").filter(code_match(c["elastography_claim_codes"]) &
                                              (F.col("event_date") <= F.lit(rt.data_end)))
              .withColumn("month", F.date_format("event_date", "yyyy-MM"))
              .groupBy(F.col("facility_id").alias("hco_id"), "month").agg(F.count("*").alias("claims_tests")))
    cap = (dev.join(claims, ["hco_id", "month"], "left").fillna({"claims_tests": 0})
           .withColumn("claims_tests", F.when(F.col("hco_id") == "", 0).otherwise(F.col("claims_tests")))
           .withColumn("capture_rate", F.col("claims_tests") / F.col("device_tests"))
           .select("device_id", "hco_id", "month", "device_tests", "claims_tests", "capture_rate"))
    rt.write(profile, "gold.c2_test_profile")
    rt.write_pandas(res, "gold.c2_site_resolution")
    rt.write(cap, "gold.c2_capture")
    cap_pd = rt.read_pandas("gold.c2_capture")
    site_total = cap_pd.groupby(["device_id", "hco_id"], as_index=False)[["device_tests", "claims_tests"]].sum()
    site_total["capture_rate"] = site_total["claims_tests"] / site_total["device_tests"]
    rt.write_pandas(site_total, "gold.c2_capture_by_site")
    n_unknown = tests.filter(F.col("category") == c["unknown_category"]).count()
    prof_total = rt.read("gold.c2_test_profile").agg(F.sum("tests")).collect()[0][0]
    rt.checks.add("01.1 every test has a category (unknown types flagged, not dropped)", int(prof_total) == n_tests,
                  f"{n_tests} tests, {n_unknown} unknown type", hard=True)
    rt.checks.add("01 every device site is matched or on the review list",
                  bool(((res["hco_id"] != "") | res["method"].str.startswith("review")).all()),
                  f"{int((res['hco_id'] != '').sum())} matched, {int((res['hco_id'] == '').sum())} to review")
    rt.checks.add("01.2 capture rate is claims / device tests",
                  bool(np.allclose(cap_pd["capture_rate"], cap_pd["claims_tests"] / cap_pd["device_tests"])))
    tests.unpersist()
    rt.summary.update(tests=n_tests, unknown_type_tests=n_unknown, sites=len(res),
                      sites_matched=int((res["hco_id"] != "").sum()),
                      overall_capture_rate=float(cap_pd["claims_tests"].sum() / cap_pd["device_tests"].sum()))
    return rt.summary


# ============================================================================================ C2-02
def conversion(rt: Runtime) -> dict:
    c = rt.cfg.task("c2")
    per = int(c["per"])
    tests = tagged_tests(rt).filter(F.col("category") == c["nit_category"])
    sites = rt.read("gold.c2_site_resolution").select("device_id", "hco_id")
    linked = tests.select("device_id", F.col("ordering_npi").alias("npi")).distinct()
    if c["linked_doctors"] == "ordering+hco":
        hm = rt.read("gold.m3a_hcp_hco_map").select(F.col("hcp_npi").alias("npi"), F.col("primary_hco").alias("hco_id"))
        linked = linked.union(sites.filter(F.col("hco_id") != "").join(hm, "hco_id").select("device_id", "npi")).distinct()
    ep = rt.read("silver.m2a_episodes")
    events = (ep.filter(F.col("D_date").isNotNull()).select(F.lit("dx").alias("ev"), F.col("D_npi").alias("npi"),
                                                            F.col("D_date").alias("d"))
              .union(ep.filter(F.col("R_date").isNotNull()).select(F.lit("starts").alias("ev"),
                                                                   F.col("R_npi").alias("npi"), F.col("R_date").alias("d"))))
    dm = (tests.groupBy("device_id", "month").agg(F.count("*").alias("tests"))
          .withColumn("m0", F.to_date(F.concat(F.col("month"), F.lit("-01"))))
          .withColumn("m_end", F.last_day("m0")))
    end = F.to_date(F.lit(rt.data_end))
    out = dm
    for w in c["lag_windows_days"]:
        w = int(w)
        hi = F.date_add("m_end", w)
        cnt = (dm.join(linked, "device_id").join(events, "npi")
               .filter((F.col("d") >= F.col("m0")) & (F.col("d") <= hi))
               .groupBy("device_id", "month").pivot("ev", ["dx", "starts"]).count().fillna(0)
               .withColumnRenamed("dx", f"dx_{w}d_raw").withColumnRenamed("starts", f"starts_{w}d_raw"))
        out = (out.join(cnt, ["device_id", "month"], "left").fillna({f"dx_{w}d_raw": 0, f"starts_{w}d_raw": 0})
               .withColumn(f"full_window_{w}d", F.date_add("m_end", w) <= end))
        for k in ("dx", "starts"):
            full = F.col(f"full_window_{w}d")
            out = (out.withColumn(f"{k}_{w}d", F.when(full, F.col(f"{k}_{w}d_raw")))
                   .withColumn(f"{k}_{w}d_per{per}", F.when(full, F.col(f"{k}_{w}d_raw") / F.col("tests") * per))
                   .drop(f"{k}_{w}d_raw"))
    lag = out.drop("m0", "m_end").orderBy("device_id", "month")
    rt.write(lag, "gold.c2_lagged")
    lag_pd = rt.read_pandas("gold.c2_lagged")
    site_total = rt.read_pandas("gold.c2_capture_by_site")
    wmax = max(int(w) for w in c["lag_windows_days"])
    rows = []
    for r in site_total.itertuples():
        lo, hi_ = wilson_ci(int(r.claims_tests), int(r.device_tests))
        lg = lag_pd[(lag_pd["device_id"] == r.device_id) & lag_pd[f"full_window_{wmax}d"].astype(bool)]
        n, k = int(lg["tests"].sum()), int(lg[f"starts_{wmax}d"].sum())
        plo, phi = poisson_ci(k)
        rows.append({"device_id": r.device_id, "hco_id": r.hco_id, "capture_rate": r.capture_rate,
                     "capture_ci95_low": lo, "capture_ci95_high": hi_, "tests_full_window": n,
                     f"starts_{wmax}d": k, f"starts_{wmax}d_per{per}": k / n * per if n else np.nan,
                     "starts_per100_ci95_low": plo / n * per if n else np.nan,
                     "starts_per100_ci95_high": phi / n * per if n else np.nan})
    rt.write_pandas(pd.DataFrame(rows), "gold.c2_site_stats")
    rt.checks.add("02 only months with a full follow-up window carry a rate",
                  bool(lag_pd.loc[~lag_pd[f"full_window_{wmax}d"].astype(bool), f"starts_{wmax}d_per{per}"].isna().all()))
    rt.checks.add("02 rates are non-negative", bool((lag_pd.filter(like="_per").fillna(0) >= 0).all().all()))
    rt.summary["device_months"] = len(lag_pd)
    return rt.summary


# ============================================================================================ C2-03
def peer_exposure_spark(rt: Runtime, first: pd.DataFrame, months: list[str], warmup: int):
    """For every doctor not yet testing at the start of a month (after the warm-up months): share of their phase-1
    neighbours already testing, and the shared-patient-weighted share. Returns pandas (summary, by month)."""
    spark = rt.spark
    e = rt.read("gold.phase1_edges")
    nb = (e.select(F.col("hcp_1").alias("d"), F.col("hcp_2").alias("nbr"), "weight")
          .union(e.select(F.col("hcp_2").alias("d"), F.col("hcp_1").alias("nbr"), "weight"))
          .groupBy("d", "nbr").agg(F.sum("weight").alias("w")))
    fm = spark.createDataFrame(first.rename(columns={"ordering_npi": "nbr", "first_month": "nbr_first"})[["nbr", "nbr_first"]])
    nb = nb.join(fm, "nbr", "left")
    docs = rt.read("gold.phase1_influence").select(F.col("hcp_npi").alias("d"))
    mdf = spark.createDataFrame(pd.DataFrame({"month": months[warmup:]}))
    own = spark.createDataFrame(first.rename(columns={"ordering_npi": "d", "first_month": "own_first"})[["d", "own_first"]])
    at_risk = (docs.crossJoin(mdf).join(own, "d", "left")
               .filter(F.col("own_first").isNull() | (F.col("own_first") >= F.col("month"))))
    hit = F.col("nbr_first").isNotNull() & (F.col("nbr_first") < F.col("month"))
    agg = (at_risk.join(nb, "d", "left")
           .groupBy("d", "month", "own_first")
           .agg(F.count("nbr").alias("deg"), F.sum(F.when(hit, 1).otherwise(0)).alias("hits"),
                F.sum("w").alias("w_all"), F.sum(F.when(hit, F.col("w")).otherwise(0)).alias("w_hit"))
           .withColumn("exposure", F.when(F.col("deg") > 0, F.col("hits") / F.col("deg")).otherwise(0.0))
           .withColumn("weighted_exposure", F.when(F.col("w_all") > 0, F.col("w_hit") / F.col("w_all")).otherwise(0.0))
           .withColumn("started", (F.col("own_first") == F.col("month")).cast("boolean")))
    agg = agg.fillna({"started": False}).cache()
    med = agg.agg(F.expr("percentile(exposure, 0.5)").alias("m")).collect()[0]["m"]
    ex = agg.withColumn("exposed", F.col("exposure") >= F.lit(med))
    summ = (ex.groupBy("exposed").agg(F.count("*").alias("doctor_months"), F.sum(F.col("started").cast("int")).alias("starts"))
            .toPandas().sort_values("exposed").reset_index(drop=True))
    summ["start_rate_per_100_doctor_months"] = summ["starts"] / summ["doctor_months"] * 100
    by_m = (ex.groupBy("month", "exposed").agg(F.count("*").alias("doctors"), F.sum(F.col("started").cast("int")).alias("starts"))
            .toPandas().sort_values(["month", "exposed"]).reset_index(drop=True))
    agg.unpersist()
    return summ, by_m, float(med)


def adoption(rt: Runtime) -> dict:
    c = rt.cfg.task("c2")
    t = tagged_tests(rt).select("device_id", "ordering_npi", "month").toPandas()
    first = t.groupby("ordering_npi", as_index=False)["month"].min().rename(columns={"month": "first_month"})
    fmap = first.set_index("ordering_npi")["first_month"]
    months = sorted(t["month"].unique())
    tm = t.groupby("month")["ordering_npi"].apply(set)
    nr = []
    for m in months:
        active = tm.get(m, set())
        new = {d for d in active if fmap[d] == m}
        nr.append(dict(month=m, testers=len(active), new_testers=len(new), repeat_testers=len(active - new)))
    nr = pd.DataFrame(nr)
    snr = []
    for (dev, m), g in t.groupby(["device_id", "month"]):
        ds = set(g["ordering_npi"])
        new = {d for d in ds if fmap[d] == m}
        snr.append(dict(device_id=dev, month=m, new_testers=len(new), repeat_testers=len(ds - new)))
    inf = rt.read_pandas("gold.phase1_influence", ["hcp_npi", "pagerank", "eigenvector"]).set_index("hcp_npi")
    is_t = inf.index.isin(set(first["ordering_npi"]))
    cent = pd.DataFrame([
        dict(group="testers", doctors=int(is_t.sum()), median_pagerank=float(inf["pagerank"][is_t].median()),
             median_eigenvector=float(inf["eigenvector"][is_t].median())),
        dict(group="non-testers", doctors=int((~is_t).sum()), median_pagerank=float(inf["pagerank"][~is_t].median()),
             median_eigenvector=float(inf["eigenvector"][~is_t].median()))])
    summ, by_m, med = peer_exposure_spark(rt, first, months, int(c["exposure_warmup_months"]))
    mw = mann_whitney(inf["pagerank"][is_t], inf["pagerank"][~is_t])
    e = summ.set_index("exposed")
    get = lambda flag, col: int(e[col].get(flag, 0))  # noqa: E731
    a, b = get(True, "starts"), get(True, "doctor_months") - get(True, "starts")
    cc, d = get(False, "starts"), get(False, "doctor_months") - get(False, "starts")
    tb = two_by_two(a, b, cc, d)
    tests = pd.DataFrame([
        dict(test="Mann-Whitney U", question="Are testers more central (phase-1 PageRank) than non-testers?",
             statistic=mw["U"], p_value=mw["p_value"],
             note=f"P(random tester more central than random non-tester) = {mw['prob_x_greater']:.2f}"),
        dict(test=tb["test"], question="Do doctors with high peer exposure (>= median) start testing more often?",
             statistic=tb.get("statistic", np.nan), p_value=tb["p_value"],
             note=f"high exposure {a}/{a + b}, low exposure {cc}/{cc + d} doctor-months; descriptive, not causal")])
    rt.write_pandas(nr, "gold.c2_new_repeat")
    rt.write_pandas(cent, "gold.c2_centrality")
    rt.write_pandas(summ, "gold.c2_peer_exposure")
    rt.write_pandas(by_m, "gold.c2_peer_exposure_by_month")
    rt.write_pandas(tests, "gold.c2_stat_tests")
    rt.write_pandas(pd.DataFrame(snr), "gold.c2_site_new_repeat")
    rt.checks.add("03 new + repeat testers = testers each month",
                  bool((nr["new_testers"] + nr["repeat_testers"] == nr["testers"]).all()))
    rt.checks.add("03 p-values between 0 and 1", tests["p_value"].dropna().between(0, 1).all())
    rt.summary.update(testers=len(first), exposure_median=med)
    return rt.summary


# ============================================================================================ C2-04
def handover_c3(rt: Runtime) -> dict:
    c = rt.cfg.task("c2")
    k = rt.min_cell
    cap = rt.read_pandas("gold.c2_capture")
    lag = rt.read_pandas("gold.c2_lagged").drop(columns=["tests", "as_of_date", "run_id", "code_list_version"],
                                                errors="ignore")
    snr = rt.read_pandas("gold.c2_site_new_repeat")[["device_id", "month", "new_testers", "repeat_testers"]]
    h = (cap.drop(columns=["as_of_date", "run_id", "code_list_version"], errors="ignore")
         .merge(lag, on=["device_id", "month"], how="left").merge(snr, on=["device_id", "month"], how="left"))
    h = h.rename(columns={"device_id": "site_id"})
    for col in ("device_tests", "claims_tests"):
        h[f"{col}_display"] = h[col].map(lambda n: str(int(n)) if not (0 < n < k) else f"<{k}")
    area = (tagged_tests(rt).filter(F.col("category") == c["nit_category"])
            .groupBy(F.col("patient_area").alias("area_id"), "month").agg(F.count("*").alias("device_tests")))
    rt.write_pandas(h, "gold.c2_to_c3_site_month")
    rt.write(area, "gold.c2_to_c3_area_month")
    rt.checks.add("04 handover table has no patient IDs", "patient_id" not in h.columns, hard=True)
    rt.checks.add("04 one row per site and month", not h.duplicated(["site_id", "month"]).any(), hard=True)
    rt.summary["site_months"] = len(h)
    return rt.summary
