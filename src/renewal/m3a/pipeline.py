"""
M3a -- HCO patient flow: how do patients move between hospitals and practices?

  M3a-01  hcp_hco_mapping()  usable claims (Spark) -> claims per doctor x HCO -> BR-05 (br05.apply_br05)
  M3a-02  handoffs()         LEAD over each patient's stages (Spark): next stage at another HCO within the window =
                             handoff; same HCO = stay; unknown HCO = unknown bucket; gap > window = dropped
  M3a-03  hco_graph()        flow matrix -> in/out strength, PageRank (no self-loops), betweenness (distance 1/w),
                             Leiden on A + A^T, modularity, retention, HHI; permutation test; Poisson-bootstrap ranks
  M3a-04  handover_c3()      one row per HCO for C3 + personalised PageRank from every HCO

Guardrails: counts only leave M3a-02 (no patient ids in gold); no access-status, market-share or causal claims.
"""
from __future__ import annotations

import networkx as nx
import numpy as np
import pandas as pd
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from renewal.graph import communities, modularity, pagerank
from renewal.m3a.br05 import apply_br05
from renewal.runtime import Runtime
from renewal.stats import modularity_permutation, wilson_ci
from renewal.utils import hco_sort_key, hhi, suppress


# ============================================================================================ M3a-01
def usable_claims(rt: Runtime) -> tuple[DataFrame, list[dict]]:
    p = rt.cfg.task("m3a")
    c = rt.read("silver.claims")
    hcos = rt.read("silver.hcos").select("hco_id", "hco_npi")
    hcps = rt.read("silver.hcps").select("hcp_npi")
    as_of = F.to_date(F.lit(rt.as_of_date))
    start = F.date_sub(as_of, int(p["lookback_days"]))
    c = (c.join(hcos.select(F.col("hco_npi").alias("hcp_npi")).withColumn("_org", F.lit(1)), "hcp_npi", "left")
          .join(hcps.withColumn("_known", F.lit(1)), "hcp_npi", "left")
          .join(hcos.select(F.col("hco_id").alias("facility_id")).withColumn("_hco", F.lit(1)), "facility_id", "left"))
    steps = [
        ("invalid NPI (excluded)", ~F.col("npi_valid")),
        ("organisation NPI in the doctor column (moved to the HCO side)", F.col("_org").isNotNull()),
        ("NPI not in the reference table", F.col("_known").isNull()),
        ("outside the 12-month lookback", (F.col("event_date") > as_of) | (F.col("event_date") <= start)),
        ("facility not in the HCO list (kept as unknown)", F.col("_hco").isNull()),
    ]
    recon = [{"step": "claims read", "rows": c.count()}]
    for why, cond in steps:
        recon.append({"step": f"dropped: {why}", "rows": c.filter(cond).count()})
        c = c.filter(~cond)
    recon.append({"step": "usable claims", "rows": c.count()})
    return c.drop("_org", "_known", "_hco"), recon


def hcp_hco_mapping(rt: Runtime) -> dict:
    p = rt.cfg.task("m3a")
    c, recon = usable_claims(rt)
    counts = (c.groupBy("hcp_npi", F.col("facility_id").alias("hco_id")).agg(F.count("*").alias("claims"))
              .toPandas())
    hcps = rt.read_pandas("silver.hcps", ["hcp_npi", "primary_parent_vid", "status"])
    hm = apply_br05(counts, hcps.rename(columns={"primary_parent_vid": "reference_parent"}), p)
    hm["status"] = hm["hcp_npi"].map(hcps.set_index("hcp_npi")["status"])
    hm["confidence"] = np.where(hm["missing"], "none", np.where(hm["uncertain"], "low",
                                np.where(hm["shared"], "medium", "high")))
    bip = counts.copy()
    bip["claim_share"] = bip["claims"] / bip.groupby("hcp_npi")["claims"].transform("sum")
    prim = hm.set_index("hcp_npi")["primary_hco"]
    bip["is_primary"] = bip["hcp_npi"].map(prim) == bip["hco_id"]
    bip = bip.sort_values(["hcp_npi", "hco_id"]).reset_index(drop=True)
    exc = hm[hm["shared"] | hm["missing"] | hm["uncertain"] | (hm["status"] != "Active")]
    chk = rt.checks
    chk.add("01-1 valid doctors in = rows out", len(hm) == len(hcps) and not hm["hcp_npi"].duplicated().any(),
            f"{len(hcps)} in, {len(hm)} out", hard=True)
    cat = hm["category"].value_counts()
    chk.add("01-2 single + multi + unaffiliated = rows", int(cat.sum()) == len(hm)
            and set(cat.index) <= {"single", "multi", "unaffiliated"}, str(cat.to_dict()), hard=True)
    dropped = sum(r["rows"] for r in recon[1:-1])
    chk.add("01-3 claims in = used + excluded", recon[0]["rows"] == recon[-1]["rows"] + dropped,
            f"{recon[0]['rows']} = {recon[-1]['rows']} + {dropped}", hard=True)
    s = bip.groupby("hcp_npi")["claim_share"].sum()
    chk.add("01-4 each doctor's shares add up to 100%", bool(((s - 1).abs() < 1e-9).all()), hard=True)
    comp = hm[(hm["method"] == "claims") & (hm["reference_parent"] != "")]
    x, n = int((comp["primary_hco"] == comp["reference_parent"]).sum()), len(comp)
    rate = x / n if n else 0.0
    target = p["reference_match_target"]
    chk.add("01-5 claims-based primary matches reference parent (quality signal)", True,
            f"{rate:.1%} match (target {target:.0%}) -> {'ok' if rate >= target else 'REVIEW the source data'}")
    episode_docs = {r[0] for r in rt.read("silver.m2a_stage_table").select("hcp_npi").distinct().collect()}
    chk.add("01 every doctor in the M2a episodes has a map row", episode_docs <= set(hm["hcp_npi"]))
    rt.write_pandas(hm, "gold.m3a_hcp_hco_map")
    rt.write_pandas(bip, "gold.m3a_bipartite_edges")
    rt.write_pandas(exc, "gold.m3a_exceptions")
    rt.write_pandas(pd.DataFrame(recon), "gold.m3a_mapping_reconciliation")
    rt.summary.update(doctors=len(hm), categories=cat.to_dict(), reference_match_rate=rate, match_x=x, match_n=n)
    return rt.summary


# ============================================================================================ M3a-02
STAGE_ORDER = {"T": 0, "D": 1, "Tx": 2, "R": 3}


def handoff_steps(stage_table: DataFrame, hmap: DataFrame, window_days: int) -> DataFrame:
    """One row per consecutive pair of a patient's stages (ordered by date, then stage order)."""
    order = F.lit(None).cast("int")
    for s, i in STAGE_ORDER.items():
        order = F.when(F.col("stage") == s, F.lit(i)).otherwise(order)
    w = Window.partitionBy("patient_id").orderBy("stage_date", "o")
    s = (stage_table.select("patient_id", "stage", "stage_date", "hcp_npi").withColumn("o", order)
         .withColumn("next_stage", F.lead("stage").over(w)).withColumn("next_date", F.lead("stage_date").over(w))
         .withColumn("next_npi", F.lead("hcp_npi").over(w)).filter(F.col("next_stage").isNotNull()))
    pm = hmap.select("hcp_npi", F.when(F.col("primary_hco") == "", None).otherwise(F.col("primary_hco")).alias("p"),
                     "category")
    s = (s.join(pm.select("hcp_npi", F.col("p").alias("from_hco"), F.col("category").alias("cat_a")), "hcp_npi", "left")
          .join(pm.select(F.col("hcp_npi").alias("next_npi"), F.col("p").alias("to_hco"),
                          F.col("category").alias("cat_b")), "next_npi", "left"))
    gap = F.datediff("next_date", "stage_date")
    kind = (F.when(gap > window_days, "dropped_window")
             .when(F.col("from_hco").isNull() | F.col("to_hco").isNull(), "unknown")
             .when(F.col("from_hco") == F.col("to_hco"), "stay").otherwise("handoff"))
    return (s.withColumn("gap_days", gap).withColumn("kind", kind)
             .withColumn("from_multi", F.coalesce((F.col("cat_a") == "multi") | (F.col("cat_b") == "multi"), F.lit(False)))
             .withColumn("stage_pair", F.concat_ws("→", "stage", "next_stage"))
             .withColumn("period", F.date_format("next_date", "yyyy-MM"))
             .fillna({"from_hco": "UNKNOWN", "to_hco": "UNKNOWN"})
             .select("patient_id", "stage", "next_stage", "stage_pair", "stage_date", "next_date", "gap_days",
                     "hcp_npi", "next_npi", "from_hco", "to_hco", "kind", "from_multi", "period"))


def handoffs(rt: Runtime) -> dict:
    p = rt.cfg.task("m3a")
    st = rt.read("silver.m2a_stage_table")
    hmap = rt.read("gold.m3a_hcp_hco_map")
    steps = handoff_steps(st, hmap, int(p["handoff_window_days"]))
    n_steps = rt.write(steps, "silver.m3a_steps")
    steps = rt.read("silver.m3a_steps")
    k = rt.min_cell
    flows = (steps.filter(F.col("kind") != "dropped_window")
             .groupBy("from_hco", "to_hco", "stage_pair", "period", "kind")
             .agg(F.countDistinct("patient_id").alias("n"), F.sum(F.col("from_multi").cast("int")).alias("n_from_multi"))
             .withColumn("n_display", F.when((F.col("n") > 0) & (F.col("n") < k), F.lit(f"<{k}"))
                         .otherwise(F.col("n").cast("string"))))
    rt.write(flows, "gold.m3a_flows")
    sens = []
    for w in p["window_sensitivity"]:
        kk = dict(handoff_steps(st, hmap, int(w)).groupBy("kind").count().collect())
        sens.append(dict(window_days=int(w), **{x: int(kk.get(x, 0)) for x in ("handoff", "stay", "unknown",
                                                                                 "dropped_window")}))
    rt.write_pandas(pd.DataFrame(sens), "gold.m3a_window_sensitivity")
    kinds = dict(steps.groupBy("kind").count().collect())
    rt.checks.add("02 every step is counted once (handoff + stay + unknown + dropped = steps)",
                  sum(kinds.values()) == n_steps, f"{n_steps} steps", hard=True)
    rt.checks.add("02 flow table holds no patient IDs", "patient_id" not in flows.columns, hard=True)
    rt.summary.update(steps=n_steps, kinds={k_: int(v) for k_, v in kinds.items()})
    return rt.summary


# ============================================================================================ M3a-03
def hco_graph_scores(matrix: pd.DataFrame, p: dict) -> tuple[pd.DataFrame, float, str]:
    """matrix: rows = from HCO, columns = to HCO, cells = steps (diagonal = stays). Works for any square table, so
    the guide's 6-HCO example is checked with the same function."""
    nodes = sorted(matrix.index, key=hco_sort_key)
    mat = matrix.reindex(index=nodes, columns=nodes, fill_value=0)
    edges = [(a, b, float(mat.loc[a, b])) for a in nodes for b in nodes if a != b and mat.loc[a, b] > 0]
    pr = pagerank(nodes, edges, p["damping"])
    G = nx.DiGraph()
    G.add_nodes_from(nodes)
    for a, b, w in edges:
        G.add_edge(a, b, weight=w, dist=1.0 / w)
    btw = nx.betweenness_centrality(G, weight="dist", normalized=False)
    und: dict = {}
    for a, b, w in edges:
        key = tuple(sorted((a, b), key=hco_sort_key))
        und[key] = und.get(key, 0) + w
    uedges = [(a, b, w) for (a, b), w in und.items()]
    comm, used = communities(nodes, uedges, p["community_method"], p["community_resolution"], p["seed"],
                             return_method=True)
    q = modularity(uedges, comm)
    rows = []
    for h in nodes:
        stays = float(mat.loc[h, h])
        out_ = float(mat.loc[h].sum() - stays)
        in_ = float(mat[h].sum() - stays)
        leavers = mat.loc[h].drop(h)
        rows.append(dict(hco_id=h, in_strength=in_, out_strength=out_, stays=stays, steps_from=stays + out_,
                         retention=stays / (stays + out_) if stays + out_ else np.nan,
                         hhi_outflow=hhi(leavers / leavers.sum()) if leavers.sum() else np.nan,
                         pagerank=pr[h], betweenness=btw[h], community=comm[h]))
    return pd.DataFrame(rows), q, used


def rank_stability(known: pd.DataFrame, nodes: list, p: dict) -> pd.DataFrame:
    """Poisson bootstrap over patients: every replicate weights each patient by an independent Poisson(1) count,
    rebuilds the matrix with those weights, recomputes PageRank and records each HCO's rank. Reports the 5th-95th
    percentile rank. (Weighting by Poisson(1) approximates resampling patients with replacement and needs no re-join.)"""
    rng = np.random.default_rng(int(p["seed"]))
    pats, pat_idx = np.unique(known["patient_id"].to_numpy(), return_inverse=True)
    idx = {h: i for i, h in enumerate(nodes)}
    off = known["from_hco"].to_numpy() != known["to_hco"].to_numpy()
    fr = known["from_hco"].map(idx).to_numpy()[off]
    to = known["to_hco"].map(idx).to_numpy()[off]
    pi = pat_idx[off]
    n = len(nodes)
    ranks = {h: [] for h in nodes}
    for _ in range(int(p["bootstrap_runs"])):
        wts = rng.poisson(1.0, size=len(pats))[pi].astype(float)
        cell = np.bincount(fr * n + to, weights=wts, minlength=n * n).reshape(n, n)
        e = [(nodes[i], nodes[j], cell[i, j]) for i, j in zip(*np.nonzero(cell))]
        pr = pagerank(nodes, e, p["damping"])
        for i, h in enumerate(sorted(nodes, key=lambda x: -pr[x])):
            ranks[h].append(i + 1)
    return pd.DataFrame([dict(hco_id=h, rank_p05=float(np.percentile(r, 5)), rank_p95=float(np.percentile(r, 95)))
                         for h, r in ranks.items()])


def hco_graph(rt: Runtime) -> dict:
    p = rt.cfg.task("m3a")
    steps = rt.read("silver.m3a_steps").filter(F.col("kind").isin("stay", "handoff"))
    mat_long = steps.groupBy("from_hco", "to_hco").agg(F.count("*").alias("n")).toPandas()
    matrix = mat_long.pivot(index="from_hco", columns="to_hco", values="n").fillna(0)
    allh = sorted(set(matrix.index) | set(matrix.columns), key=hco_sort_key)
    matrix = matrix.reindex(index=allh, columns=allh, fill_value=0)
    scores, q, used = hco_graph_scores(matrix, p)
    hcos = rt.read_pandas("silver.hcos", ["hco_id", "hco_name", "system_id"]).set_index("hco_id")
    scores["hco_name"] = scores["hco_id"].map(hcos["hco_name"])
    scores["system_id"] = scores["hco_id"].map(hcos["system_id"])
    scores["community_method"] = used
    # statistics
    comm = dict(zip(scores["hco_id"], scores["community"]))
    und: dict = {}
    for a, b, w in mat_long[mat_long["from_hco"] != mat_long["to_hco"]].itertuples(index=False):
        key = tuple(sorted((a, b), key=hco_sort_key))
        und[key] = und.get(key, 0) + w
    perm = modularity_permutation([(a, b, float(w)) for (a, b), w in und.items()], comm, modularity,
                                  n_perm=int(p["permutation_runs"]), seed=int(p["seed"]))
    known = steps.select("patient_id", "from_hco", "to_hco").toPandas()
    stab = rank_stability(known, allh, p)
    base_rank = scores.set_index("hco_id")["pagerank"].rank(ascending=False, method="first").astype(int)
    stab.insert(1, "pagerank_rank", stab["hco_id"].map(base_rank))
    hm = rt.read_pandas("gold.m3a_hcp_hco_map", ["method", "reference_parent", "primary_hco"])
    comp = hm[(hm["method"] == "claims") & (hm["reference_parent"] != "")]
    x, n = int((comp["primary_hco"] == comp["reference_parent"]).sum()), len(comp)
    lo, hi = wilson_ci(x, n)
    tests = pd.DataFrame([
        dict(test="modularity permutation (null model)", question="Are the communities tighter than chance?",
             statistic=perm["Q"], p_value=perm["p_value"],
             note=f"real Q {perm['Q']:.3f} vs shuffled networks {perm['null_mean']:.3f} +/- {perm['null_sd']:.3f}"),
        dict(test="Wilson 95% interval", question="Claims-based primary = reference parent (check 5)",
             statistic=x / n if n else np.nan, p_value=np.nan, note=f"{x}/{n}, 95% CI {lo:.1%} to {hi:.1%}")])
    # system roll-up and funnel by doctor category
    sysmap = rt.read("silver.hcos").select("hco_id", "system_id")
    roll = (steps.join(sysmap.select(F.col("hco_id").alias("from_hco"), F.col("system_id").alias("from_sys")), "from_hco")
            .join(sysmap.select(F.col("hco_id").alias("to_hco"), F.col("system_id").alias("to_sys")), "to_hco")
            .withColumn("kind_sys", F.when(F.col("from_sys") == F.col("to_sys"), "stay").otherwise("handoff"))
            .groupBy("from_sys", "to_sys", "kind_sys").agg(F.countDistinct("patient_id").alias("n")))
    cat = rt.read("gold.m3a_hcp_hco_map").select("hcp_npi", "category")
    fun = (rt.read("silver.m2a_stage_table").join(cat, "hcp_npi", "left").fillna({"category": "unaffiliated"})
           .groupBy("category").pivot("stage", ["T", "D", "Tx", "R"]).agg(F.countDistinct("patient_id")).fillna(0))
    rt.write_pandas(mat_long.sort_values(["from_hco", "to_hco"]), "gold.m3a_matrix")
    rt.write_pandas(scores, "gold.m3a_hco_scores")
    rt.write_pandas(tests, "gold.m3a_stat_tests")
    rt.write_pandas(stab.sort_values("pagerank_rank"), "gold.m3a_rank_stability")
    rt.write(roll, "gold.m3a_system_rollup")
    rt.write(fun, "gold.m3a_funnel_by_category")
    rt.checks.add("03 PageRank adds up to 1", abs(scores["pagerank"].sum() - 1) < 1e-9, hard=True)
    rt.checks.add("03 matrix total = stays + handoffs", int(mat_long["n"].sum()) == steps.count(), hard=True)
    rt.checks.add("03 retention between 0 and 1", scores["retention"].dropna().between(0, 1).all())
    rt.checks.add("03 community method recorded", used in ("leiden", "louvain"), used)
    rt.summary.update(modularity=q, communities=int(scores["community"].nunique()), community_method=used,
                      permutation_p=perm["p_value"])
    return rt.summary


# ============================================================================================ M3a-04
def handover_c3(rt: Runtime) -> dict:
    p = rt.cfg.task("m3a")
    scores = rt.read_pandas("gold.m3a_hco_scores")
    m = rt.read_pandas("gold.m3a_matrix")
    nodes = list(scores["hco_id"])
    edges = [(a, b, float(n)) for a, b, n in m[m["from_hco"] != m["to_hco"]][["from_hco", "to_hco", "n"]]
             .itertuples(index=False)]
    rows = []
    for src in nodes:
        for dst, v in pagerank(nodes, edges, p["damping"], personalization={src: 1.0}).items():
            rows.append(dict(source_hco=src, target_hco=dst, ppr=v))
    ppr = pd.DataFrame(rows)
    reach = ppr[ppr["source_hco"] != ppr["target_hco"]].groupby("source_hco")["ppr"].sum()
    out = scores[["hco_id", "in_strength", "pagerank", "community", "retention", "stays", "steps_from"]].copy()
    out["ppr_reach_outside_self"] = out["hco_id"].map(reach)
    rt.write_pandas(out, "gold.m3a_for_c3")
    rt.write_pandas(ppr, "gold.m3a_ppr")
    rt.checks.add("04 personalised PageRank from each HCO adds up to 1",
                  bool(((ppr.groupby("source_hco")["ppr"].sum() - 1).abs() < 1e-9).all()), hard=True)
    rt.checks.add("04 one handover row per HCO", out["hco_id"].is_unique and len(out) == len(scores), hard=True)
    rt.summary["hcos"] = len(out)
    return rt.summary


__all__ = ["hcp_hco_mapping", "handoffs", "hco_graph", "handover_c3", "suppress"]
