"""
C3 -- Fixed device placement: where should the next Velacur fixed devices go?

  C3-01/02 factors_eligibility()  eligibility (operations data) with a written reason, catchments, area demand (Spark),
                                  and the five factors per HCO
  C3-03    placement_engine()     z-scores -> weighted composite -> greedy pick with coverage and community spread
                                  -> bench -> swap check -> Poisson pick stability -> weight sensitivity (Spearman)
                                  -> decision-log template (C3-04/05 are the business cycle: select, approve, confirm)

Factors (all PROPOSED until signed off; weights in config/tasks/c3.yaml):
  demand      liver tests from areas inside the catchment in the last demand_window_days: device tests (C2-04, by
              patient area) + claims liver tests by the patient's home area, excluding claims that ARE captured device
              tests at device sites (no double count)
  reach       mean z of: M3a in-strength, personalised-PageRank reach outside the site (M3a-04), mean phase-1
              eigenvector of the site's doctors (M3a-01 map)
  conversion  share of patients first tested by the site's doctors who start Rezdiffra within conversion_window_days
              (observed denominator, M2a), shrunk toward the overall rate (empirical Bayes)
  overlap     largest Jaccard overlap between the site's catchment and an existing device's catchment (penalty)
  access      share of catchment lives in plans whose in-force rule accepts the test (Market Access)
"""
from __future__ import annotations

import json

import numpy as np
import pandas as pd
from pyspark.sql import functions as F

from renewal.c3 import core
from renewal.runtime import Runtime
from renewal.spark_ops import code_match
from renewal.stats import spearman
from renewal.utils import hco_sort_key, zscore

STAMP = ("as_of_date", "run_id", "code_list_version")


def _drop_stamp(df: pd.DataFrame) -> pd.DataFrame:
    return df.drop(columns=[c for c in STAMP if c in df.columns])


# ============================================================================================ C3-01 / 02
def area_demand(rt: Runtime) -> pd.Series:
    c = rt.cfg.task("c3")
    c2 = rt.cfg.task("c2")
    end = pd.Timestamp(rt.data_end)
    lo = end - pd.Timedelta(days=int(c["demand_window_days"]))
    dev = (rt.read("gold.c2_to_c3_area_month").filter(F.col("month") >= F.lit(lo.strftime("%Y-%m")))
           .groupBy("area_id").agg(F.sum("device_tests").alias("n")).toPandas().set_index("area_id")["n"])
    device_hcos = rt.read("gold.c2_site_resolution").filter(F.col("hco_id") != "").select(
        F.col("hco_id").alias("facility_id")).distinct().withColumn("_dev", F.lit(1))
    tested = code_match(rt.cfg.stage_codes()[c["demand_stage"]])
    captured = code_match(c2["elastography_claim_codes"]) & F.col("_dev").isNotNull()
    cl = (rt.read("silver.claims").join(device_hcos, "facility_id", "left")
          .filter(tested & ~captured & (F.col("event_date") > F.lit(lo.strftime("%Y-%m-%d")).cast("date"))
                  & (F.col("event_date") <= F.lit(rt.data_end).cast("date")))
          .join(rt.read("silver.patients").select("patient_id", "area_id"), "patient_id")
          .groupBy("area_id").agg(F.count("*").alias("n")).toPandas().set_index("area_id")["n"])
    return dev.astype(float).add(cl.astype(float), fill_value=0).sort_index()


def conversion_by_hco(rt: Runtime, hmap: pd.DataFrame) -> tuple[pd.DataFrame, float]:
    """Observed denominator: patients whose first test is at least conversion_window_days before data_end."""
    c = rt.cfg.task("c3")
    w = int(c["conversion_window_days"])
    end = F.lit(rt.data_end).cast("date")
    ep = (rt.read("silver.m2a_episodes").filter(F.col("T_date").isNotNull() & (F.col("T_date") <= F.date_sub(end, w)))
          .withColumn("conv", F.col("R_date").isNotNull() & (F.col("R_date") >= F.col("T_date"))
                      & (F.col("R_date") <= F.date_add("T_date", w))))
    tot = ep.agg(F.count("*").alias("n"), F.sum(F.col("conv").cast("int")).alias("x")).collect()[0]
    p0 = float(tot["x"] or 0) / tot["n"] if tot["n"] else 0.0
    m = rt.spark.createDataFrame(hmap[["hcp_npi", "primary_hco"]].rename(columns={"hcp_npi": "T_npi"}))
    g = (ep.join(m, "T_npi").filter(F.col("primary_hco") != "")
         .groupBy(F.col("primary_hco").alias("hco_id"))
         .agg(F.count("*").alias("n"), F.sum(F.col("conv").cast("int")).alias("x")).toPandas())
    return g.set_index("hco_id"), p0


def access_table(rt: Runtime) -> pd.DataFrame:
    """Lives by area with an 'accepted' flag from the plan rule in force in the area's region."""
    c = rt.cfg.task("c3")
    as_of = rt.as_of_date
    rules = rt.read_pandas("silver.plan_rules", ["plan", "region", "effective_from", "effective_to", "test_acceptance"])
    to = rules["effective_to"].fillna("")
    live = rules[(rules["effective_from"] <= as_of) & ((to == "") | (to >= as_of))]
    region = rt.read_pandas("silver.areas", ["area_id", "region"]).set_index("area_id")["region"]
    lives = rt.read_pandas("silver.area_plan_lives", ["area_id", "payer_plan", "lives"])
    lives["lives"] = lives["lives"].astype(int)
    lives["region"] = lives["area_id"].map(region)
    acc = lives.merge(live[["plan", "region", "test_acceptance"]], left_on=["payer_plan", "region"],
                      right_on=["plan", "region"], how="left")
    acc["accepted"] = acc["test_acceptance"].fillna("").str.contains(c["accepted_test_phrase"], regex=False)
    return acc


def factors_eligibility(rt: Runtime) -> dict:
    c = rt.cfg.task("c3")
    hcos = rt.read_pandas("silver.hcos", ["hco_id", "hco_name", "metro", "region", "latitude", "longitude"])
    hcos = hcos.iloc[sorted(range(len(hcos)), key=lambda i: hco_sort_key(hcos["hco_id"].iat[i]))].reset_index(drop=True)
    ops = rt.read_pandas("silver.site_ops").set_index("hco_id")
    areas = rt.read_pandas("silver.areas", ["area_id", "latitude", "longitude"])
    catch = core.catchments(hcos, areas, float(c["catchment_km"]))
    dem = area_demand(rt)
    existing = sorted(set(rt.read_pandas("gold.c2_site_resolution", ["hco_id"])["hco_id"]) - {""})
    m3 = rt.read_pandas("gold.m3a_for_c3").set_index("hco_id")
    hmap = rt.read_pandas("gold.m3a_hcp_hco_map", ["hcp_npi", "primary_hco"])
    eig = rt.read_pandas("gold.phase1_influence", ["hcp_npi", "eigenvector"]).set_index("hcp_npi")["eigenvector"]
    eig_by_hco = hmap.assign(e=hmap["hcp_npi"].map(eig).fillna(0.0)).groupby("primary_hco")["e"].mean()
    g, p0 = conversion_by_hco(rt, hmap)
    k = float(c["conversion_shrink_patients"])
    conv = (g["x"] + k * p0) / (g["n"] + k)
    acc = access_table(rt)
    d = dem.to_dict()
    rows = []
    for h in hcos.itertuples():
        reasons = []
        o = ops.loc[h.hco_id] if h.hco_id in ops.index else None
        if o is None:
            reasons.append("no operations data")
        else:
            if o["has_device"] == "Y" or h.hco_id in existing:
                reasons.append("already has a device")
            if o["ready"] != "Y":
                reasons.append("not ready")
            if int(o["capacity_tests_per_week"]) < int(c["min_capacity_tests_per_week"]):
                reasons.append("capacity below minimum")
            if int(o["lead_time_weeks"]) > int(c["max_lead_time_weeks"]):
                reasons.append("lead time too long")
        areas_in = catch[h.hco_id]
        a = acc[acc["area_id"].isin(areas_in)]
        tot = a["lives"].sum()
        rows.append(dict(
            hco_id=h.hco_id, hco_name=h.hco_name, metro=h.metro, region=h.region,
            eligible=not reasons, ineligible_reason="; ".join(reasons), catchment_areas=len(areas_in),
            demand=float(sum(d.get(x, 0) for x in areas_in)),
            in_strength=float(m3["in_strength"].get(h.hco_id, 0.0)),
            ppr_reach=float(m3["ppr_reach_outside_self"].get(h.hco_id, 0.0)),
            doctor_eigenvector=float(eig_by_hco.get(h.hco_id, 0.0)),
            conversion=float(conv.get(h.hco_id, p0)), conversion_patients=int(g["n"].get(h.hco_id, 0)),
            overlap=max([core.jaccard(areas_in, catch[e]) for e in existing if e in catch], default=0.0),
            access=float(a.loc[a["accepted"], "lives"].sum() / tot) if tot else 0.0,
            community=int(m3["community"].get(h.hco_id, 0)) if h.hco_id in m3.index else 0))
    f = pd.DataFrame(rows)
    el = f["eligible"]
    f["reach"] = np.nan
    f.loc[el, "reach"] = (zscore(f.loc[el, "in_strength"]) + zscore(f.loc[el, "ppr_reach"])
                          + zscore(f.loc[el, "doctor_eigenvector"])) / 3
    rt.write_pandas(f, "gold.c3_site_factors")
    rt.write_pandas(pd.DataFrame([dict(hco_id=h, area_id=a) for h, s in catch.items() for a in sorted(s)],
                                 columns=["hco_id", "area_id"]), "gold.c3_catchments")
    rt.write_pandas(dem.rename("tests").rename_axis("area_id").reset_index(), "gold.c3_area_demand")
    rt.checks.add("02 every HCO is either eligible or has a written reason",
                  bool((f["eligible"] | (f["ineligible_reason"] != "")).all()), hard=True)
    rt.checks.add("02 at least n_pick eligible sites", int(el.sum()) >= int(c["n_pick"]),
                  f"{int(el.sum())} eligible of {len(f)}")
    rt.checks.add("01 factor values are finite for eligible sites",
                  bool(np.isfinite(f.loc[el, core.FACTORS].to_numpy(float)).all()), hard=True)
    rt.checks.add("01 conversion is a rate between 0 and 1", bool(f["conversion"].between(0, 1).all()))
    rt.summary.update(hcos=len(f), eligible=int(el.sum()), demand_total=float(dem.sum()), overall_conversion=p0)
    return rt.summary


# ============================================================================================ C3-03
def _inputs(rt: Runtime):
    f = _drop_stamp(rt.read_pandas("gold.c3_site_factors"))
    f["eligible"] = f["eligible"].astype(bool)
    cat = rt.read_pandas("gold.c3_catchments", ["hco_id", "area_id"])
    catch = {h: set() for h in f["hco_id"]}
    for h, a in zip(cat["hco_id"], cat["area_id"]):
        catch[h].add(a)
    dem = rt.read_pandas("gold.c3_area_demand", ["area_id", "tests"]).set_index("area_id")["tests"].astype(float)
    return f, catch, dem


def placement_engine(rt: Runtime) -> dict:
    c = rt.cfg.task("c3")
    w = {k: float(v) for k, v in c["weights"].items()}
    n_pick, n_bench, cap, mnd = int(c["n_pick"]), int(c["n_bench"]), int(c["max_per_community"]), float(c["min_new_demand"])
    f, catch, dem = _inputs(rt)
    ranked, rounds, bench, covered = core.select(f, catch, dem, w, n_pick, n_bench, cap, mnd)
    ranked = ranked.sort_values(["composite", "hco_id"], ascending=[False, True]).reset_index(drop=True)
    ranked["composite_rank"] = np.arange(1, len(ranked) + 1)
    picks = list(rounds["hco_id"])
    swaps = core.swap_check(picks, list(bench["hco_id"]), catch, dem)
    el = f[f["eligible"]].reset_index(drop=True)
    base_comp = ranked.set_index("hco_id")["composite"]
    sens = []
    for fac in w:
        alt = core.reweight(w, fac, float(c["weight_sensitivity_step"]))
        _, rr, _, _ = core.select(f, catch, dem, alt, n_pick, n_bench, cap, mnd)
        comp = core.composite(el, alt).set_index("hco_id")["composite"]
        sens.append(dict(changed_factor=fac, weights=json.dumps({k: round(v, 4) for k, v in alt.items()}),
                         picks=" ".join(rr["hco_id"]), same_as_base=len(set(rr["hco_id"]) & set(picks)),
                         of=len(picks), spearman_vs_base=spearman(base_comp.loc[comp.index], comp)))
    counts = core.pick_stability(f, catch, dem, w, c)
    stab = pd.DataFrame([dict(hco_id=h, picked_in_base=h in picks,
                              pick_probability=counts.get(h, 0) / int(c["bootstrap_runs"])) for h in el["hco_id"]])
    stab = stab.sort_values(["pick_probability", "hco_id"], ascending=[False, True]).reset_index(drop=True)
    log = pd.DataFrame([dict(cycle=1, hco_id=h, score_vintage=rt.as_of_date, engine_rank=i + 1, decision="pending",
                             reason="", decided_by="", decided_at="") for i, h in enumerate(picks)],
                       columns=["cycle", "hco_id", "score_vintage", "engine_rank", "decision", "reason", "decided_by",
                                "decided_at"])
    rt.write_pandas(ranked, "gold.c3_ranked")
    rt.write_pandas(rounds, "gold.c3_picks")
    rt.write_pandas(bench, "gold.c3_bench")
    rt.write_pandas(swaps, "gold.c3_swap_check")
    rt.write_pandas(pd.DataFrame(sens), "gold.c3_weight_sensitivity")
    rt.write_pandas(stab, "gold.c3_pick_stability")
    rt.write_pandas(log, "gold.c3_decision_log")
    chk = rt.checks
    chk.add("03 weights: absolute values add up to 1", abs(sum(abs(v) for v in w.values()) - 1) < 1e-9, hard=True)
    chk.add("03 z-scores have mean 0 across eligible sites", bool(all(abs(ranked[f"z_{x}"].mean()) < 1e-9 for x in w)))
    chk.add("03 every pick adds new demand (min_new_demand)",
            bool((rounds["uncovered_demand_added"] >= mnd).all()) if len(rounds) else True,
            f"{len(picks)} of {n_pick} slots filled" + ("" if len(picks) == n_pick else
                                                        " -- stopped early: no other site adds new demand"))
    chk.add("03 picks are eligible, distinct and within the cap", set(picks) <= set(el["hco_id"])
            and len(picks) == len(set(picks)) and len(picks) <= n_pick, hard=True)
    chk.add("03 community spread respected",
            bool(rounds.groupby("community").size().max() <= cap) if len(rounds) else True)
    chk.add("03 bench does not repeat a pick", not set(bench["hco_id"]) & set(picks))
    chk.add("03 pick probabilities between 0 and 1", bool(stab["pick_probability"].between(0, 1).all()))
    chk.add("03 uncovered demand added in each round (informational)", True,
            "rounds: " + ", ".join(f"{x:.0f}" for x in rounds["uncovered_demand_added"]))
    rt.summary.update(picks=picks, bench=list(bench["hco_id"]),
                      demand_covered=float(sum(dem.get(a, 0) for a in covered)), demand_total=float(dem.sum()),
                      swap_suggestions=len(swaps))
    return rt.summary
