"""
phase1.py -- the phase-1 doctor network that M2a, C2 and C3 use (PageRank groups, centrality, eigenvector).

source: build     (synthetic runs) rebuild it with the phase-1 pipeline's own rules:
                  one row per (doctor, patient) with the EARLIEST visit; an arrow hcp_1 -> hcp_2 for each pair of
                  CONSECUTIVE doctors in a patient's order, on different days; weight = distinct patients; keep if
                  weight >= min_weight OR either doctor has >= min_breadth distinct counterparts; patients seen by more
                  than max_hcp_per_patient doctors are skipped. Scores: degree, weighted PageRank, eigenvector.
source: existing  read the phase-1 pipeline's edges and influence tables (names in the environment file) for one network.
"""
from __future__ import annotations

import pandas as pd
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from renewal.graph import components, eigenvector, pagerank, per_component
from renewal.runtime import Runtime


def build_edges_spark(claims: DataFrame, hcps: DataFrame, p: dict, data_end: str) -> DataFrame:
    v = (claims.filter(F.col("npi_valid") & (F.col("event_date") <= F.lit(data_end)))
         .join(hcps.select("hcp_npi"), "hcp_npi"))
    fv = v.groupBy("patient_id", "hcp_npi").agg(F.min("event_date").alias("d"))
    n = fv.groupBy("patient_id").agg(F.count("*").alias("n")).filter(F.col("n") <= p["max_hcp_per_patient"])
    fv = fv.join(n.select("patient_id"), "patient_id")
    w = Window.partitionBy("patient_id").orderBy("d", "hcp_npi")
    pairs = (fv.withColumn("next_hcp", F.lead("hcp_npi").over(w)).withColumn("next_d", F.lead("d").over(w))
             .filter(F.col("next_hcp").isNotNull() & (F.col("next_d") > F.col("d"))))
    weights = pairs.groupBy(F.col("hcp_npi").alias("hcp_1"), F.col("next_hcp").alias("hcp_2")).agg(
        F.countDistinct("patient_id").alias("weight"))
    deg = (weights.select(F.col("hcp_1").alias("h")).union(weights.select(F.col("hcp_2").alias("h")))
           .groupBy("h").agg(F.count("*").alias("breadth")))
    out = (weights.join(deg.withColumnRenamed("h", "hcp_1").withColumnRenamed("breadth", "b1"), "hcp_1")
           .join(deg.withColumnRenamed("h", "hcp_2").withColumnRenamed("breadth", "b2"), "hcp_2"))
    keep = (F.col("weight") >= p["min_weight"]) | (F.col("b1") >= p["min_breadth"]) | (F.col("b2") >= p["min_breadth"])
    return out.filter(keep).select("hcp_1", "hcp_2", "weight")


def score(edges: pd.DataFrame, hcps: pd.DataFrame, damping: float) -> pd.DataFrame:
    nodes = sorted(set(edges["hcp_1"]) | set(edges["hcp_2"]))
    e = [(a, b, float(x)) for a, b, x in zip(edges["hcp_1"], edges["hcp_2"], edges["weight"])]
    pr = pagerank(nodes, e, damping)
    eig = per_component(eigenvector, nodes, e)
    deg = pd.concat([edges["hcp_1"], edges["hcp_2"]]).value_counts()
    t = hcps.loc[hcps["hcp_npi"].isin(nodes), ["hcp_npi", "madrigal_specialty"]].copy()
    t["degree"] = t["hcp_npi"].map(deg).astype(int)
    t["pagerank"] = t["hcp_npi"].map(pr)
    t["eigenvector"] = t["hcp_npi"].map(eig)
    # ties (equal scores up to float noise) are broken by NPI so ranks are reproducible across machines
    t = t.assign(_pr=t["pagerank"].round(12)).sort_values(["_pr", "hcp_npi"], ascending=[False, True])
    t["pagerank_rank"] = range(1, len(t) + 1)
    t = t.drop(columns="_pr")
    t["component"] = t["hcp_npi"].map({u: i for i, comp in enumerate(components(nodes, e)) for u in comp})
    return t.sort_values("pagerank_rank").reset_index(drop=True)


def run(rt: Runtime) -> dict:
    p = rt.cfg.task("phase1")
    if p["source"] == "existing":
        edges = rt.spark.read.table(p["edges_table"])
        infl = rt.spark.read.table(p["influence_table"])
        if p.get("network"):
            edges = edges.filter(F.col("patient_segment_network") == p["network"])
            infl = infl.filter(F.col("patient_segment_network") == p["network"])
        edges = edges.select("hcp_1", "hcp_2", "weight")
        infl = infl.select(F.col("hcp_id").alias("hcp_npi"), "degree", F.col("pagerank_score").alias("pagerank"),
                           F.col("eigenvector_centrality").alias("eigenvector"))
        n_e, n_i = rt.write(edges, "gold.phase1_edges"), rt.write(infl, "gold.phase1_influence")
    else:
        edges = build_edges_spark(rt.read("silver.claims"), rt.read("silver.hcps"), p, rt.data_end)
        e_pd = edges.orderBy("hcp_1", "hcp_2").toPandas()
        hcps = rt.read_pandas("silver.hcps", ["hcp_npi", "madrigal_specialty"])
        infl = score(e_pd, hcps, float(p["damping"]))
        n_e, n_i = rt.write_pandas(e_pd, "gold.phase1_edges"), rt.write_pandas(infl, "gold.phase1_influence")
        rt.checks.add("PageRank adds up to 1", abs(infl["pagerank"].sum() - 1) < 1e-9, hard=True)
    rt.checks.add("phase-1 edges present", n_e > 0, f"{n_e} edges", hard=True)
    rt.checks.add("phase-1 scores present", n_i > 0, f"{n_i} doctors", hard=True)
    rt.summary.update(edges=n_e, doctors=n_i, source=p["source"])
    return {"edges": n_e, "doctors": n_i}
