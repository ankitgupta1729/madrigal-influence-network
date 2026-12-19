"""
C4 -- Endo -> GI/Hep partnerships: Fabric steps.

  C4-01 plan_rules()        Market Access rules in force on the snapshot date (silver.plan_rules -> gold.c4_plan_rules)
  C4-02 subnetwork_hubs()   MASH-relevant visits (Spark) -> doctor-pair links (Spark) -> communities, endo -> GI/Hep
                            subnetwork, disparity-filter backbone, ranked partner hubs
  C4-03 gaps_candidates()   endo status, gap list, inferred partner suggestions with plan-rule coverage,
                            sensitivity grid, time-split backtest
  C4-04 evidence_pack()     guardrail checks over the published tables, multiple-testing note, run summary

The heavy work (claims -> visits -> doctor pairs) runs in Spark; the pair table is small, so the graph maths runs on the
driver in renewal.c4.core. Observed links and inferred suggestions are always kept apart.
"""
from __future__ import annotations

import pandas as pd
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from renewal.c4 import core
from renewal.runtime import Runtime
from renewal.spark_ops import is_valid_npi_col
from renewal.stats import auc
from renewal.utils import PATIENT_COLUMNS, suppress

LIMITATIONS = [
    "Links come from shared patients, not referrals (claims carry no referring doctor).",
    "Suggested partners are INFERRED and kept separate from OBSERVED links.",
    "A shared hospital alone is never treated as a partnership.",
    "No field use before Madrigal review and Legal / Privacy / Compliance clearance.",
]


# ============================================================================================ shared helpers
def _settings(rt: Runtime) -> tuple[dict, dict]:
    return rt.cfg.task("c4"), rt.cfg.plan_requirements()


def doctors(rt: Runtime) -> pd.DataFrame:
    """Doctors with specialty group and BR-05 primary HCO (M3a-01), indexed by NPI."""
    h = rt.read_pandas("silver.hcps", ["hcp_npi", "full_name", "madrigal_specialty", "specialty_group", "metro",
                                       "region", "latitude", "longitude"])
    m = rt.read_pandas("gold.m3a_hcp_hco_map", ["hcp_npi", "primary_hco"]).drop_duplicates("hcp_npi")
    h = h.merge(m, on="hcp_npi", how="left").fillna({"primary_hco": ""})
    if h["hcp_npi"].duplicated().any():
        raise ValueError("silver.hcps has duplicate NPIs")
    return h.rename(columns={"specialty_group": "group"}).sort_values("hcp_npi").set_index("hcp_npi", drop=False)


def relevant_visits(rt: Runtime, as_of: str, lookback_days: int) -> tuple[DataFrame, list[dict]]:
    """Claims -> visits (patient, doctor, date, plan) kept when: valid NPI, readable date, inside
    (as_of - lookback, as_of], MASH-relevant (the patient has an M2a episode) and the doctor is in the HCP table.
    Every dropped row is counted (visits read = kept + dropped)."""
    c = rt.read("silver.claims").select("claim_id", "patient_id", "hcp_npi", "event_date", "payer_plan")
    rel = rt.read("silver.m2a_episodes").select("patient_id").distinct().withColumn("_rel", F.lit(1))
    known = rt.read("silver.hcps").select("hcp_npi").distinct().withColumn("_known", F.lit(1))
    c = c.join(rel, "patient_id", "left").join(known, "hcp_npi", "left")
    end = F.to_date(F.lit(as_of))
    start = F.date_sub(end, int(lookback_days))
    steps = [("invalid NPI (not 10 digits / fails Luhn check)", ~is_valid_npi_col(F.col("hcp_npi"))),
             ("unreadable date", F.col("event_date").isNull()),
             ("dated after the snapshot date", F.col("event_date") > end),
             ("before the lookback window", F.col("event_date") <= start),
             ("not MASH-relevant", F.col("_rel").isNull()),
             ("doctor not in the HCP table (no specialty)", F.col("_known").isNull())]
    recon = [{"step": "visits read", "rows_dropped": 0, "rows": c.count()}]
    for why, cond in steps:
        recon.append({"step": why, "rows_dropped": c.filter(cond).count(), "rows": None})
        c = c.filter(~cond)
    c = c.drop("_rel", "_known")
    recon.append({"step": "visits kept", "rows_dropped": 0, "rows": c.count()})
    return c, recon


def build_links(visits: DataFrame, p: dict) -> DataFrame:
    """Doctor-pair links (hcp_a < hcp_b) from each patient's FIRST visit with each doctor. Patients seen by more than
    max_hcp_per_patient doctors are removed. rule "shared": every pair of the patient's doctors; rule "consecutive":
    only consecutive doctors in first-visit order, on different days (the phase-1 hand-off rule)."""
    fv = visits.groupBy("patient_id", "hcp_npi").agg(F.min("event_date").alias("d"))
    n = fv.groupBy("patient_id").agg(F.count("*").alias("n"))
    fv = fv.join(n.filter(F.col("n") <= int(p["max_hcp_per_patient"])).select("patient_id"), "patient_id")
    if p["link_rule"] == "shared":
        a = fv.select("patient_id", F.col("hcp_npi").alias("hcp_a"), F.col("d").alias("da"))
        b = fv.select("patient_id", F.col("hcp_npi").alias("hcp_b"), F.col("d").alias("db"))
        pr = a.join(b, "patient_id").filter(F.col("hcp_a") < F.col("hcp_b")).withColumn("when", F.greatest("da", "db"))
    else:
        w = Window.partitionBy("patient_id").orderBy("d", "hcp_npi")
        s = (fv.withColumn("nh", F.lead("hcp_npi").over(w)).withColumn("nd", F.lead("d").over(w))
             .filter(F.col("nh").isNotNull() & (F.col("nd") > F.col("d"))))
        a_first = F.col("hcp_npi") < F.col("nh")
        pr = s.select("patient_id",
                      F.least("hcp_npi", "nh").alias("hcp_a"), F.greatest("hcp_npi", "nh").alias("hcp_b"),
                      F.when(a_first, F.col("d")).otherwise(F.col("nd")).alias("da"),
                      F.when(a_first, F.col("nd")).otherwise(F.col("d")).alias("db"),
                      F.col("nd").alias("when"))
    return (pr.groupBy("hcp_a", "hcp_b").agg(
        F.countDistinct("patient_id").alias("shared"),
        F.sum((F.col("da") < F.col("db")).cast("int")).alias("a_first"),
        F.sum((F.col("db") < F.col("da")).cast("int")).alias("b_first"),
        F.sum((F.col("da") == F.col("db")).cast("int")).alias("same_day"),
        F.date_format(F.min("when"), "yyyy-MM-dd").alias("first_seen"),
        F.date_format(F.max("when"), "yyyy-MM-dd").alias("last_seen"))
        .select(*core.LINK_COLUMNS))


def endo_profiles(visits: DataFrame, endo_npis: list[str], spark) -> tuple[pd.Series, pd.DataFrame]:
    """MASH-relevant patients per endo, and each endo's plan mix (plan on the patient's first visit with that endo).
    Aggregates only: no patient ids leave Spark."""
    endos = spark.createDataFrame(pd.DataFrame({"hcp_npi": endo_npis}))
    ev = visits.join(endos, "hcp_npi")
    rel = ev.groupBy("hcp_npi").agg(F.countDistinct("patient_id").alias("n")).toPandas()
    w = Window.partitionBy("hcp_npi", "patient_id").orderBy("event_date", "claim_id")
    first = ev.withColumn("_r", F.row_number().over(w)).filter(F.col("_r") == 1)
    mix = first.groupBy("hcp_npi", "payer_plan").agg(F.count("*").alias("patients")).toPandas()
    mix = mix.sort_values(["hcp_npi", "payer_plan"]).reset_index(drop=True)
    mix["share"] = mix["patients"] / mix.groupby("hcp_npi")["patients"].transform("sum")
    return rel.set_index("hcp_npi")["n"], mix


def _links_pd(df: DataFrame) -> pd.DataFrame:
    out = df.toPandas()
    for c in ("shared", "a_first", "b_first", "same_day"):
        out[c] = out[c].astype(int)
    return out.sort_values(["hcp_a", "hcp_b"]).reset_index(drop=True)


def _plan_rules(rt: Runtime) -> pd.DataFrame:
    r = rt.read_pandas("gold.c4_plan_rules")
    return r.drop(columns=[c for c in ("as_of_date", "run_id", "code_list_version") if c in r.columns])


# ============================================================================================ C4-01
def plan_rules(rt: Runtime) -> dict:
    _, allowed = _settings(rt)
    raw = rt.read_pandas("silver.plan_rules")
    raw = raw.drop(columns=[c for c in raw.columns if c.startswith("_") or c in ("as_of_date", "run_id",
                                                                                 "code_list_version")])
    r = core.effective_plan_rules(raw, rt.as_of_date, allowed)
    rt.write_pandas(r, "gold.c4_plan_rules")
    live = r[r["in_force"]]
    rt.checks.add("01 every requirement maps to allowed specialties", set(r["requirement"]) <= set(allowed), hard=True)
    rt.checks.add("01 at most one live rule per plan and region", not live.duplicated(["plan", "region"]).any(),
                  f"{len(live)} of {len(r)} rules in force", hard=True)
    rt.summary.update(rules=len(r), rules_in_force=len(live))
    return rt.summary


# ============================================================================================ C4-02
def subnetwork_hubs(rt: Runtime) -> dict:
    p, _ = _settings(rt)
    k = rt.min_cell
    visits, recon = relevant_visits(rt, rt.as_of_date, int(p["lookback_days"]))
    rt.write(visits, "silver.c4_visits")
    visits = rt.read("silver.c4_visits")
    rt.write(build_links(visits, p), "silver.c4_links")
    links = _links_pd(rt.read("silver.c4_links"))
    info = doctors(rt)
    comm, used = core.link_communities(links, p)
    rt.write_pandas(pd.DataFrame({"hcp_npi": list(comm), "community": list(comm.values())})
                    .assign(community_method=used), "silver.c4_communities")
    eg = core.endo_gi_links(links, info["group"])
    dsp = core.disparity_filter(eg, float(p["alpha"]), bool(p["single_link_is_significant"]))
    bb = dsp[dsp["backbone"]].reset_index(drop=True)
    hubs, endo_hubs, scores = core.hub_scores(bb, info, eg, p)
    wk = int(p["weak_tie_below"])
    obs = dsp.copy()
    obs["endo_name"] = obs["endo"].map(info["full_name"])
    obs["gi_name"] = obs["gi"].map(info["full_name"])
    obs["label"] = "observed"
    obs["evidence_type"] = "shared patients (not referrals)"
    obs["confidence"] = ["high" if b and s >= wk else "medium" if b or s >= wk else "low"
                         for b, s in zip(obs["backbone"], obs["shared"])]
    obs["shared_display"] = obs["shared"].map(lambda n: suppress(n, k))
    obs = obs[["endo", "endo_name", "gi", "gi_name", "shared", "shared_display", "endo_first", "gi_first", "same_day",
               "k_endo", "p_endo", "alpha_endo", "sig_endo", "k_gi", "p_gi", "alpha_gi", "sig_gi", "alpha_min",
               "backbone", "confidence", "first_seen", "last_seen", "label", "evidence_type"]]
    hubs["in_strength_display"] = hubs["in_strength"].map(lambda n: suppress(n, k))
    n_tests = int(dsp["alpha_endo"].notna().sum() + dsp["alpha_gi"].notna().sum())
    mt = pd.DataFrame([dict(
        disparity_tests=n_tests, alpha=float(p["alpha"]), expected_false_keeps_if_all_noise=n_tests * float(p["alpha"]),
        links_kept=int(dsp["backbone"].sum()),
        note="Each link is tested from both ends; with many tests some 'significant' links are luck. Compare links "
             "kept with tests x alpha; the backbone is a filter, not proof of a partnership.")])
    rt.write_pandas(pd.DataFrame(recon), "gold.c4_visit_reconciliation")
    rt.write_pandas(obs, "gold.c4_observed_links")
    rt.write_pandas(hubs, "gold.c4_partner_hubs")
    rt.write_pandas(endo_hubs, "gold.c4_endo_hubs")
    rt.write_pandas(mt, "gold.c4_multiple_testing")
    chk = rt.checks
    dropped = sum(x["rows_dropped"] for x in recon)
    chk.add("1 visits read = kept + dropped (every row accounted for)", recon[0]["rows"] == recon[-1]["rows"] + dropped,
            f"{recon[0]['rows']} = {recon[-1]['rows']} + {dropped}", hard=True)
    chk.add("3 subnetwork links are endo -> GI/Hep only", bool((eg["endo"].map(info["group"]) == "ENDO").all()
            and (eg["gi"].map(info["group"]) == "GIHEP").all()), f"{len(eg)} links")
    chk.add("4 no self-links or duplicate pairs", bool((links["hcp_a"] < links["hcp_b"]).all()
            and not links.duplicated(["hcp_a", "hcp_b"]).any()), f"{len(links)} links", hard=True)
    chk.add("5 backbone is a subset of the subnetwork", len(bb) <= len(eg), f"{len(bb)} of {len(eg)} kept")
    chk.add("6 hub in-strength = backbone patients", int(hubs["in_strength"].sum()) == int(bb["shared"].sum()))
    pr, au = sum(scores["pagerank"].values()), sum(scores["authority"].values())
    chk.add("7 PageRank and HITS authority each add up to 1", abs(pr - 1) < 1e-9 and abs(au - 1) < 1e-9,
            f"PageRank {pr:.12f} · authority {au:.12f}")
    chk.add("12 observed links all have shared patients and evidence dates", bool((eg["shared"] >= 1).all()
            and (eg["first_seen"] <= eg["last_seen"]).all()))
    rt.summary.update(visits_kept=recon[-1]["rows"], all_links=len(links), endo_gi_links=len(eg),
                      backbone_links=len(bb), hubs=len(hubs), communities=len(set(comm.values())),
                      community_method=used)
    return rt.summary


# ============================================================================================ C4-03
def _base(rt: Runtime, links: pd.DataFrame, info: pd.DataFrame, comm: dict, visits: DataFrame,
          rules: pd.DataFrame) -> dict:
    endos = info[info["group"] == "ENDO"][["hcp_npi", "full_name", "madrigal_specialty", "metro", "region",
                                          "primary_hco"]].reset_index(drop=True)
    relevant, mix = endo_profiles(visits, endos["hcp_npi"].tolist(), rt.spark)
    return dict(info=info, links=links, endo_gi=core.endo_gi_links(links, info["group"]), community=comm,
                endos=endos, relevant=relevant, plan_mix=mix, plan_rules=rules)


def backtest(rt: Runtime, info: pd.DataFrame, p: dict, allowed: dict) -> pd.DataFrame:
    """Time-split check of the suggestion score:
      1. pretend today is `backtest_horizon_days` earlier; build links from the past window only;
      2. score EVERY not-yet-linked endo x GI/Hep pair (no distance / contact / plan filters);
      3. look at the next `backtest_horizon_days`: which pairs started sharing patients?
      4. AUC = chance a pair that did link scores above one that did not (0.5 = coin flip);
         precision@3 = share of each endo's top-3 suggestions that came true, vs the random rate."""
    h = int(p["backtest_horizon_days"])
    cut = (pd.Timestamp(rt.as_of_date) - pd.Timedelta(days=h)).strftime("%Y-%m-%d")
    past_v, _ = relevant_visits(rt, cut, int(p["lookback_days"]))
    past_links = _links_pd(build_links(past_v, p))
    fut_v, _ = relevant_visits(rt, rt.as_of_date, h)
    future = core.endo_gi_links(_links_pd(build_links(fut_v, p)), info["group"])
    comm, _ = core.link_communities(past_links, p)
    base = _base(rt, past_links, info, comm, past_v, pd.DataFrame(columns=["plan", "region", "requirement",
                                                                         "in_force"]))
    eg = base["endo_gi"]
    linked_before = set(zip(eg["endo"], eg["gi"]))
    new_links = set(zip(future["endo"], future["gi"])) - linked_before
    wide = dict(p, max_distance_km=1e9, min_common_contacts=0, top_k=10 ** 9)
    cand, _, _ = core.suggest_partners(base["endos"], info, past_links, eg, sorted(set(eg["gi"])), comm,
                                       base["plan_mix"], base["plan_rules"], allowed, wide, apply_rules=False)
    cand["linked_later"] = [(e, g) in new_links for e, g in zip(cand["endo_npi"], cand["gi_npi"])]
    pos, neg = cand[cand["linked_later"]], cand[~cand["linked_later"]]
    rows = [dict(score=label, auc=auc(sign * pos[col], sign * neg[col]))
            for col, sign, label in [("score", 1, "C4 composite score"), ("adamic_adar", 1, "Adamic-Adar only"),
                                     ("jaccard", 1, "Jaccard only"), ("distance_km", -1, "closeness only (-distance)")]]
    top3 = cand.sort_values(["endo_npi", "score"], ascending=[True, False]).groupby("endo_npi").head(3)
    out = pd.DataFrame(rows)
    out["precision_at_3"] = [float(top3["linked_later"].mean()) if s == "C4 composite score" else float("nan")
                             for s in out["score"]]
    out["random_rate"] = float(cand["linked_later"].mean()) if len(cand) else float("nan")
    out["pairs_scored"] = len(cand)
    out["pairs_linked_later"] = int(cand["linked_later"].sum())
    out["cutoff_date"] = cut
    return out


def gaps_candidates(rt: Runtime) -> dict:
    p, allowed = _settings(rt)
    k = rt.min_cell
    info = doctors(rt)
    links = _links_pd(rt.read("silver.c4_links"))
    cm = rt.read_pandas("silver.c4_communities", ["hcp_npi", "community"])
    comm = dict(zip(cm["hcp_npi"], cm["community"].astype(int)))
    rules = _plan_rules(rt)
    base = _base(rt, links, info, comm, rt.read("silver.c4_visits"), rules)
    a = core.analyse(base, p, allowed, float(p["alpha"]), int(p["weak_tie_below"]), int(p["min_relevant_patients"]))
    cand = core.describe_candidates(a["candidates"], info, links, p, a["rules_pending"])
    gaps = a["gaps"].copy()
    n_c = cand.groupby("endo_npi").size() if len(cand) else pd.Series(dtype=int)
    gaps["n_candidates"] = gaps["hcp_npi"].map(n_c).fillna(0).astype(int)
    gaps["strongest_partner_name"] = gaps["strongest_partner"].map(info["full_name"]).fillna("")
    gaps["relevant_patients_display"] = gaps["relevant_patients"].map(lambda n: suppress(n, k))
    cand_cols = ["endo_npi", "endo_name", "rank", "gi_npi", "gi_name", "gi_specialty", "gi_hco", "score",
                 "c_adamic_adar", "c_jaccard", "c_same_hco", "c_same_community", "c_distance", "common_contacts",
                 "common_contact_npis", "jaccard", "adamic_adar", "same_hco", "same_community", "distance_km",
                 "plan_coverage", "plan_note", "plan_ok", "rules_status", "confidence", "evidence", "label"]
    cand = cand[cand_cols] if len(cand) else pd.DataFrame(columns=cand_cols)
    excl = a["candidates_excluded"]
    excl = excl.drop(columns=[c for c in ("rank",) if c in excl.columns])
    rows = []
    for al in p["sensitivity"]["alpha"]:
        for wk in p["sensitivity"]["weak_tie_below"]:
            for mp in p["sensitivity"]["min_relevant_patients"]:
                r = core.analyse(base, p, allowed, float(al), int(wk), int(mp))
                st = r["endo_status"]["status"].value_counts()
                rows.append(dict(alpha=float(al), weak_tie_below=int(wk), min_relevant_patients=int(mp),
                                 backbone_links=len(r["backbone"]), hubs=int(r["backbone"]["gi"].nunique()),
                                 partnered=int(st.get("partnered", 0)), weak=int(st.get("weak", 0)),
                                 isolates=int(st.get("isolate", 0)), low_volume=int(st.get("low_volume", 0)),
                                 suggestions=len(r["candidates"])))
    bt = backtest(rt, info, p, allowed)
    rt.write_pandas(a["endo_status"], "gold.c4_endo_status")
    rt.write_pandas(gaps, "gold.c4_endo_gaps")
    rt.write_pandas(cand, "gold.c4_candidate_partners")
    rt.write_pandas(excl, "gold.c4_candidates_excluded")
    rt.write_pandas(pd.DataFrame(rows), "gold.c4_sensitivity")
    rt.write_pandas(bt, "gold.c4_backtest")
    chk = rt.checks
    endo_set = set(info.loc[info["group"] == "ENDO", "hcp_npi"])
    st = a["endo_status"]
    chk.add("2 every endo has exactly one status row", set(st["hcp_npi"]) == endo_set
            and not st["hcp_npi"].duplicated().any(), f"{len(endo_set)} endos", hard=True)
    linked = set(zip(base["endo_gi"]["endo"], base["endo_gi"]["gi"]))
    pairs = set(zip(cand["endo_npi"], cand["gi_npi"]))
    chk.add("8 no suggestion repeats an observed link (inferred kept separate)", not (pairs & linked),
            f"{len(pairs)} suggestions", hard=True)
    if len(cand):
        chk.add("9 every suggestion has network evidence and is labelled 'inferred'",
                bool((cand["common_contacts"] >= p["min_common_contacts"]).all() and (cand["label"] == "inferred").all()))
        chk.add("10 suggestions respect distance, top-k and plan rules",
                bool((cand["distance_km"] <= p["max_distance_km"]).all()
                     and cand.groupby("endo_npi").size().max() <= p["top_k"] and cand["plan_ok"].all()))
        chk.add("11 suggestions only for gap endos", set(cand["endo_npi"]) <= set(gaps["hcp_npi"]))
    chk.add("13 gap rules hold", bool((gaps["relevant_patients"] >= p["min_relevant_patients"]).all()
            and (gaps["strongest_shared"] < p["weak_tie_below"]).all()))
    chk.add("backtest scored pairs and found later links", int(bt["pairs_scored"].iloc[0]) > 0,
            f"{int(bt['pairs_scored'].iloc[0])} pairs, {int(bt['pairs_linked_later'].iloc[0])} linked later")
    vc = st["status"].value_counts()
    rt.summary.update({s: int(vc.get(s, 0)) for s in core.STATUS_ORDER})
    rt.summary.update(suggestions=len(cand), suggestions_excluded_by_plan=len(excl),
                      plan_rules_status="rules pending" if a["rules_pending"] else "rules applied",
                      backtest_auc=float(bt["auc"].iloc[0]))
    return rt.summary


# ============================================================================================ C4-04
PUBLISHED = ["gold.c4_plan_rules", "gold.c4_observed_links", "gold.c4_partner_hubs", "gold.c4_endo_hubs",
             "gold.c4_endo_status", "gold.c4_endo_gaps", "gold.c4_candidate_partners", "gold.c4_candidates_excluded",
             "gold.c4_sensitivity", "gold.c4_backtest", "gold.c4_multiple_testing", "gold.c4_visit_reconciliation"]


def evidence_pack(rt: Runtime) -> dict:
    """Re-reads every published C4 table and checks the guardrails across them; the summary is the run record."""
    p, _ = _settings(rt)
    k = rt.min_cell
    t = {n: rt.read_pandas(n) for n in PUBLISHED}
    chk = rt.checks
    leaked = {n: sorted(PATIENT_COLUMNS & set(df.columns)) for n, df in t.items() if PATIENT_COLUMNS & set(df.columns)}
    chk.add("no published table carries patient-level columns", not leaked, str(leaked or "none"), hard=True)
    for n, col in (("gold.c4_observed_links", "shared"), ("gold.c4_partner_hubs", "in_strength"),
                   ("gold.c4_endo_gaps", "relevant_patients")):
        df = t[n]
        ok = all(suppress(v, k) == d for v, d in zip(df[col], df[f"{col}_display"])) if len(df) else True
        chk.add(f"small cells suppressed in {n}.{col}_display (< {k})", ok)
    obs, cand = t["gold.c4_observed_links"], t["gold.c4_candidate_partners"]
    chk.add("observed and inferred are labelled apart", set(obs["label"]) <= {"observed"}
            and set(cand["label"]) <= {"inferred"}, hard=True)
    chk.add("suggestions never repeat an observed link",
            not (set(zip(cand["endo_npi"], cand["gi_npi"])) & set(zip(obs["endo"], obs["gi"]))), hard=True)
    st = t["gold.c4_endo_status"]["status"].value_counts()
    sens = t["gold.c4_sensitivity"]
    base_row = sens[(sens["alpha"] == float(p["alpha"])) & (sens["weak_tie_below"] == int(p["weak_tie_below"]))
                    & (sens["min_relevant_patients"] == int(p["min_relevant_patients"]))]
    chk.add("sensitivity grid reproduces the chosen settings", len(base_row) == 1
            and int(base_row["weak"].iloc[0]) == int(st.get("weak", 0))
            and int(base_row["isolates"].iloc[0]) == int(st.get("isolate", 0))
            and int(base_row["suggestions"].iloc[0]) == len(cand))
    run_ids = {r for df in t.values() if "run_id" in df.columns for r in df["run_id"].unique()}
    rt.summary.update(
        parameters={k_: p[k_] for k_ in ("link_rule", "alpha", "weak_tie_below", "min_relevant_patients",
                                          "max_distance_km", "weights")},
        counts={"backbone_links": int(obs["backbone"].astype(bool).sum()), "hubs": len(t["gold.c4_partner_hubs"]),
                **{s: int(st.get(s, 0)) for s in core.STATUS_ORDER}, "suggestions": len(cand)},
        tables=PUBLISHED, source_run_ids=sorted(run_ids), limitations=LIMITATIONS)
    return rt.summary
