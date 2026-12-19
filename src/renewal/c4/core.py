"""
C4 core analysis in pandas / numpy / scipy: everything after the doctor-pair link table.

The link table (one row per doctor pair) is small, so -- exactly like the phase-1 "exact solvers" -- the graph maths
runs on the driver. Every function takes the flat task settings `p` (config/tasks/c4.yaml) so the same code serves
the pipeline, the sensitivity grid, the time-split backtest and the unit tests.

  effective_plan_rules  C4-01   rules in force on the snapshot date; overlapping rules are an error
  endo_gi_links         C4-02.1 endo <-> GI/Hep pairs from the all-specialty link table, written endo -> gi
  disparity_filter      C4-02.2 backbone: keep links that are unusually strong for at least one end
  hub_scores            C4-02.3 strength, PageRank, eigenvector, HITS on the backbone -> ranked partner hubs
  classify_endos        C4-03.1 partnered / weak / isolate / low_volume
  suggest_partners      C4-03.2 link prediction (Adamic-Adar, Jaccard, same HCO, same community, distance) with
                                 plan-rule coverage; vectorised with sparse matrices
"""
from __future__ import annotations

import numpy as np
import pandas as pd
from scipy import sparse

from renewal.graph import communities as _communities
from renewal.graph import eigenvector, hits, pagerank, per_component
from renewal.utils import haversine_km

STATUS_ORDER = ["partnered", "weak", "isolate", "low_volume"]
LINK_COLUMNS = ["hcp_a", "hcp_b", "shared", "a_first", "b_first", "same_day", "first_seen", "last_seen"]


# ============================================================================================ C4-01
def effective_plan_rules(rules: pd.DataFrame, as_of: str, allowed: dict[str, list[str]]) -> pd.DataFrame:
    """Adds in_force (effective_from <= as_of <= effective_to, open end allowed). Every requirement must have an
    allowed-specialty mapping (reference/plan_requirements.csv); two live rules for one (plan, region) is an error."""
    if rules.empty:
        return rules.assign(in_force=pd.Series(dtype=bool))
    r = rules.copy()
    to = r["effective_to"].fillna("")
    r["in_force"] = (r["effective_from"] <= as_of) & ((to == "") | (to >= as_of))
    unknown = set(r["requirement"]) - set(allowed)
    if unknown:
        raise ValueError(f"plan_rules: requirement(s) with no allowed_specialties mapping: {sorted(unknown)}")
    live = r[r["in_force"]]
    dup = live.duplicated(["plan", "region"], keep=False)
    if dup.any():
        raise ValueError(f"plan_rules: overlapping rules for {live[dup][['plan', 'region']].values.tolist()}")
    return r


# ============================================================================================ C4-02
def endo_gi_links(links: pd.DataFrame, group: pd.Series) -> pd.DataFrame:
    """Only pairs with one endo and one GI/Hep doctor, written endo -> gi (group: hcp_npi -> ENDO / GIHEP / OTHER)."""
    ga, gb = links["hcp_a"].map(group), links["hcp_b"].map(group)
    ab = links[(ga == "ENDO") & (gb == "GIHEP")]
    ba = links[(ga == "GIHEP") & (gb == "ENDO")]
    e1 = pd.DataFrame({"endo": ab["hcp_a"], "gi": ab["hcp_b"], "shared": ab["shared"], "endo_first": ab["a_first"],
                       "gi_first": ab["b_first"], "same_day": ab["same_day"],
                       "first_seen": ab["first_seen"], "last_seen": ab["last_seen"]})
    e2 = pd.DataFrame({"endo": ba["hcp_b"], "gi": ba["hcp_a"], "shared": ba["shared"], "endo_first": ba["b_first"],
                       "gi_first": ba["a_first"], "same_day": ba["same_day"],
                       "first_seen": ba["first_seen"], "last_seen": ba["last_seen"]})
    out = pd.concat([e1, e2], ignore_index=True)
    for c in ("shared", "endo_first", "gi_first", "same_day"):
        out[c] = out[c].astype(int)
    return out.sort_values(["endo", "gi"]).reset_index(drop=True)


def disparity_filter(eg: pd.DataFrame, alpha: float, single_is_significant: bool = False) -> pd.DataFrame:
    """Serrano-Boguna-Vespignani disparity filter, both ends of each link.
    p = link patients / all patients of that doctor's links, k = that doctor's number of links,
    alpha_ij = (1 - p) ** (k - 1) = chance of a link at least this strong if the doctor spread patients at random.
    Keep the link when alpha < threshold at the endo end OR at the GI/Hep end. A doctor with one link (k = 1) cannot be
    tested: that end is undecided and the other end decides; an isolated pair (both ends k = 1) is kept."""
    d = eg.copy()
    for side in ("endo", "gi"):
        strength = d.groupby(side)["shared"].transform("sum")
        k = d.groupby(side)["shared"].transform("size")
        d[f"k_{side}"] = k
        d[f"p_{side}"] = d["shared"] / strength
        d[f"alpha_{side}"] = np.where(k > 1, (1 - d[f"p_{side}"]) ** (k - 1), np.nan)
        d[f"sig_{side}"] = np.where(k > 1, d[f"alpha_{side}"] < alpha, single_is_significant).astype(bool)
    d["alpha_min"] = d[["alpha_endo", "alpha_gi"]].min(axis=1)
    both_single = (d["k_endo"] == 1) & (d["k_gi"] == 1)
    d["backbone"] = d["sig_endo"] | d["sig_gi"] | both_single
    return d


def hub_scores(bb: pd.DataFrame, info: pd.DataFrame, eg_all: pd.DataFrame, p: dict):
    """Ranks GI/Hep doctors (partner hubs) and endos (senders) on the backbone (endo -> gi, weight = shared).
    GI/Hep rank = mean of the ranks on in-strength, PageRank, eigenvector and HITS authority (ties: strength, NPI)."""
    edges = [(a, b, float(w)) for a, b, w in zip(bb["endo"], bb["gi"], bb["shared"])]
    nodes = sorted(set(bb["endo"]) | set(bb["gi"]))
    pr = pagerank(nodes, edges, d=p["damping"], tol=p.get("tolerance", 1e-12), max_iter=p.get("max_iter", 10000))
    hub, auth = per_component(hits, nodes, edges)
    eig = per_component(eigenvector, nodes, edges)
    all_in = eg_all.groupby("gi")["shared"].sum()
    g = (bb.groupby("gi").agg(in_strength=("shared", "sum"), endos_linked=("endo", "nunique")).reset_index()
         .rename(columns={"gi": "hcp_npi"}))
    g["all_links_strength"] = g["hcp_npi"].map(all_in).astype(int)
    g["pagerank"] = g["hcp_npi"].map(pr)
    g["eigenvector"] = g["hcp_npi"].map(eig)
    g["authority"] = g["hcp_npi"].map(auth)
    keys = ("in_strength", "pagerank", "eigenvector", "authority")
    for c in keys:
        g[f"rank_{c}"] = g[c].rank(ascending=False, method="min").astype(int)
    g["mean_rank"] = g[[f"rank_{c}" for c in keys]].mean(axis=1)
    g = g.sort_values(["mean_rank", "in_strength", "hcp_npi"], ascending=[True, False, True]).reset_index(drop=True)
    g["hub_rank"] = np.arange(1, len(g) + 1)
    for c in ("full_name", "madrigal_specialty", "metro", "region", "primary_hco"):
        g[c] = g["hcp_npi"].map(info[c])
    e = (bb.groupby("endo").agg(out_strength=("shared", "sum"), gis_linked=("gi", "nunique")).reset_index()
         .rename(columns={"endo": "hcp_npi"}))
    e["hub_score"] = e["hcp_npi"].map(hub)
    e = e.sort_values(["hub_score", "hcp_npi"], ascending=[False, True]).reset_index(drop=True)
    e["endo_hub_rank"] = np.arange(1, len(e) + 1)
    for c in ("full_name", "madrigal_specialty", "metro", "primary_hco"):
        e[c] = e["hcp_npi"].map(info[c])
    return g, e, {"pagerank": pr, "hub": hub, "authority": auth, "eigenvector": eig}


def link_communities(links: pd.DataFrame, p: dict) -> tuple[dict, str]:
    """Communities (Leiden; Louvain fallback) on the whole shared-patient network, weight = shared patients."""
    edges = [(a, b, float(w)) for a, b, w in zip(links["hcp_a"], links["hcp_b"], links["shared"])]
    nodes = sorted(set(links["hcp_a"]) | set(links["hcp_b"]))
    return _communities(nodes, edges, p["community_method"], float(p.get("community_resolution", 1.0)),
                        int(p["seed"]), return_method=True)


# ============================================================================================ C4-03
def classify_endos(endos: pd.DataFrame, eg: pd.DataFrame, bb: pd.DataFrame, relevant: pd.Series,
                   min_patients: int, weak_below: int) -> pd.DataFrame:
    """low_volume: fewer than min_patients MASH-relevant patients; isolate: no GI/Hep link; weak: strongest GI/Hep
    link has fewer than weak_below shared patients; partnered: otherwise."""
    e = endos.copy()
    e["relevant_patients"] = e["hcp_npi"].map(relevant).fillna(0).astype(int)
    best = eg.sort_values(["endo", "shared", "gi"], ascending=[True, False, True]).drop_duplicates("endo")
    e["gi_links"] = e["hcp_npi"].map(eg.groupby("endo").size()).fillna(0).astype(int)
    e["strongest_shared"] = e["hcp_npi"].map(best.set_index("endo")["shared"]).fillna(0).astype(int)
    e["strongest_partner"] = e["hcp_npi"].map(best.set_index("endo")["gi"]).fillna("")
    e["backbone_partners"] = e["hcp_npi"].map(bb.groupby("endo").size()).fillna(0).astype(int)
    e["status"] = np.where(e["relevant_patients"] < min_patients, "low_volume",
                           np.where(e["strongest_shared"] == 0, "isolate",
                                    np.where(e["strongest_shared"] < weak_below, "weak", "partnered")))
    return e.sort_values("hcp_npi").reset_index(drop=True)


def plan_coverage_table(pairs: pd.DataFrame, mix: pd.DataFrame, region: pd.Series, rules_live: pd.DataFrame,
                        allowed: dict) -> pd.DataFrame:
    """For each (endo_npi, gi_specialty): share of the endo's patients whose plan lets that specialty prescribe.
    A plan with no rule in the endo's region counts as 'no restriction'. No plan data at all -> 1.0."""
    rule = {(a, b): c for a, b, c in zip(rules_live["plan"], rules_live["region"], rules_live["requirement"])}
    mix_by = {k: g for k, g in mix.groupby("hcp_npi")}
    rows = []
    for endo, spec in pairs[["endo_npi", "gi_specialty"]].drop_duplicates().itertuples(index=False):
        m = mix_by.get(endo)
        if m is None or m.empty:
            rows.append((endo, spec, 1.0, "no plan data"))
            continue
        cov, notes = 0.0, []
        for plan, share in zip(m["payer_plan"], m["share"]):
            req = rule.get((plan, region.get(endo)))
            if req is None:
                cov += share
                notes.append(f"{plan}: no rule")
            elif spec in allowed[req]:
                cov += share
            else:
                notes.append(f"{plan}: {req}")
        rows.append((endo, spec, float(cov), "; ".join(notes)))
    return pd.DataFrame(rows, columns=["endo_npi", "gi_specialty", "plan_coverage", "plan_note"])


def _adjacency(links: pd.DataFrame):
    """Unweighted symmetric adjacency (CSR) of the all-specialty link table and the node index."""
    nodes = np.array(sorted(set(links["hcp_a"]) | set(links["hcp_b"])))
    idx = {u: i for i, u in enumerate(nodes)}
    a = links["hcp_a"].map(idx).to_numpy()
    b = links["hcp_b"].map(idx).to_numpy()
    n = len(nodes)
    m = sparse.coo_matrix((np.ones(len(a) * 2), (np.r_[a, b], np.r_[b, a])), shape=(n, n)).tocsr()
    m.data[:] = 1.0
    return m, nodes, idx


def suggest_partners(gaps: pd.DataFrame, info: pd.DataFrame, links: pd.DataFrame, eg: pd.DataFrame,
                     pool: list, comm: dict, mix: pd.DataFrame, rules: pd.DataFrame, allowed: dict, p: dict,
                     apply_rules: bool | None = None):
    """Link prediction for every gap endo against the candidate pool (GI/Hep doctors active on the backbone) that have
    no link with this endo yet, within max_distance_km and with >= min_common_contacts shared contacts.

        common contacts  |N(e) & N(g)|                      on the all-specialty shared-patient network
        Jaccard          |N(e) & N(g)| / |N(e) | N(g)|
        Adamic-Adar      sum over common contacts z of 1 / ln(degree z)
        score            sum of weight x feature, features scaled to [0, 1] within each endo (AA, Jaccard by max;
                         distance as 1 - km / max_distance_km; same HCO / same community 0 or 1)

    Plan rules: candidates whose plan coverage < plan_min_coverage are removed (returned separately). Returns
    (kept top_k per endo, excluded, rules_pending)."""
    w = p["weights"]
    maxd = float(p["max_distance_km"])
    apply_rules = p["apply_plan_rules"] if apply_rules is None else apply_rules
    rules_live = rules[rules["in_force"].astype(bool)] if len(rules) else rules
    rules_pending = (not apply_rules) or len(rules_live) == 0
    empty = pd.DataFrame(columns=["endo_npi", "gi_npi", "rank"])
    if gaps.empty or not len(pool) or links.empty:
        return empty, empty.drop(columns="rank"), rules_pending
    A, nodes, idx = _adjacency(links)
    deg = np.asarray(A.sum(axis=1)).ravel()
    inv_log = np.zeros_like(deg)
    inv_log[deg > 1] = 1.0 / np.log(deg[deg > 1])
    pairs = gaps[["hcp_npi"]].rename(columns={"hcp_npi": "endo_npi"}).merge(
        pd.DataFrame({"gi_npi": sorted(pool)}), how="cross")
    linked = pd.MultiIndex.from_arrays([eg["endo"], eg["gi"]])
    pairs = pairs[~pd.MultiIndex.from_frame(pairs[["endo_npi", "gi_npi"]]).isin(linked)].reset_index(drop=True)
    lat, lon = info["latitude"].astype(float), info["longitude"].astype(float)
    pairs["distance_km"] = haversine_km(pairs["endo_npi"].map(lat).to_numpy(), pairs["endo_npi"].map(lon).to_numpy(),
                                        pairs["gi_npi"].map(lat).to_numpy(), pairs["gi_npi"].map(lon).to_numpy())
    pairs = pairs[pairs["distance_km"] <= maxd].reset_index(drop=True)
    ie = pairs["endo_npi"].map(idx)
    ig = pairs["gi_npi"].map(idx)
    has = ie.notna() & ig.notna()
    pairs["common_contacts"] = 0
    pairs["adamic_adar"] = 0.0
    pairs["jaccard"] = 0.0
    if has.any():
        e_i, g_i = ie[has].astype(int).to_numpy(), ig[has].astype(int).to_numpy()
        Ae, Ag = A[e_i], A[g_i]
        common = np.asarray(Ae.multiply(Ag).sum(axis=1)).ravel()
        aa = np.asarray(Ae.multiply(Ag).multiply(inv_log[None, :]).sum(axis=1)).ravel()
        union = deg[e_i] + deg[g_i] - common
        pairs.loc[has, "common_contacts"] = common.astype(int)
        pairs.loc[has, "adamic_adar"] = np.round(aa, 12)          # stable ties whatever the summation order
        pairs.loc[has, "jaccard"] = np.where(union > 0, common / np.where(union > 0, union, 1), 0.0)
    pairs = pairs[pairs["common_contacts"] >= int(p["min_common_contacts"])].reset_index(drop=True)
    if pairs.empty:
        return empty, empty.drop(columns="rank"), rules_pending
    hco = info["primary_hco"].fillna("")
    pairs["same_hco"] = (pairs["endo_npi"].map(hco) != "") & (pairs["endo_npi"].map(hco) == pairs["gi_npi"].map(hco))
    pairs["same_community"] = [comm.get(e, -1) == comm.get(g, -2) for e, g in zip(pairs["endo_npi"], pairs["gi_npi"])]
    g = pairs.groupby("endo_npi")
    aa_max, jac_max = g["adamic_adar"].transform("max"), g["jaccard"].transform("max")
    pairs["c_adamic_adar"] = w["adamic_adar"] * np.where(aa_max > 0, pairs["adamic_adar"] / aa_max.where(aa_max > 0, 1), 0.0)
    pairs["c_jaccard"] = w["jaccard"] * np.where(jac_max > 0, pairs["jaccard"] / jac_max.where(jac_max > 0, 1), 0.0)
    pairs["c_same_hco"] = w["same_hco"] * pairs["same_hco"].astype(float)
    pairs["c_same_community"] = w["same_community"] * pairs["same_community"].astype(float)
    pairs["c_distance"] = w["distance"] * (1 - pairs["distance_km"] / maxd)
    pairs["score"] = pairs[["c_adamic_adar", "c_jaccard", "c_same_hco", "c_same_community", "c_distance"]].sum(axis=1)
    pairs["gi_specialty"] = pairs["gi_npi"].map(info["madrigal_specialty"])
    if rules_pending:
        pairs["plan_coverage"], pairs["plan_note"], pairs["plan_ok"] = 1.0, "rules pending", True
    else:
        cov = plan_coverage_table(pairs, mix, info["region"], rules_live, allowed)
        pairs = pairs.merge(cov, on=["endo_npi", "gi_specialty"], how="left")
        pairs["plan_ok"] = pairs["plan_coverage"] >= float(p["plan_min_coverage"]) - 1e-12
    pairs = pairs.sort_values(["endo_npi", "score", "adamic_adar", "distance_km", "gi_npi"],
                              ascending=[True, False, False, True, True]).reset_index(drop=True)
    excl = pairs[~pairs["plan_ok"]].reset_index(drop=True)
    cand = pairs[pairs["plan_ok"]].groupby("endo_npi", sort=False).head(int(p["top_k"])).copy()
    cand["rank"] = cand.groupby("endo_npi").cumcount() + 1
    cand = cand.reset_index(drop=True)
    return cand, excl, rules_pending


def describe_candidates(cand: pd.DataFrame, info: pd.DataFrame, links: pd.DataFrame, p: dict,
                        rules_pending: bool) -> pd.DataFrame:
    """Adds confidence, names, the shared-contact NPIs (at most evidence_contacts_listed) and an evidence sentence."""
    if cand.empty:
        return cand
    c = cand.copy()
    conf = p["confidence"]
    c["confidence"] = np.where((c["common_contacts"] >= conf["high_min_contacts"]) & c["same_community"], "high",
                               np.where((c["common_contacts"] >= conf["medium_min_contacts"]) | c["same_community"],
                                        "medium", "low"))
    nbr: dict[str, set] = {}
    for a, b in zip(links["hcp_a"], links["hcp_b"]):
        nbr.setdefault(a, set()).add(b)
        nbr.setdefault(b, set()).add(a)
    lim = int(p.get("evidence_contacts_listed", 10))
    c["common_contact_npis"] = [" ".join(sorted(nbr.get(e, set()) & nbr.get(g, set()))[:lim])
                                for e, g in zip(c["endo_npi"], c["gi_npi"])]
    c["gi_name"] = c["gi_npi"].map(info["full_name"])
    c["gi_hco"] = c["gi_npi"].map(info["primary_hco"])
    c["endo_name"] = c["endo_npi"].map(info["full_name"])

    def ev(r):
        parts = [f"{r.common_contacts} shared contact{'s' if r.common_contacts != 1 else ''}", f"{r.distance_km:.0f} km"]
        if r.same_hco:
            parts.append(f"same HCO {r.gi_hco}")
        if r.same_community:
            parts.append("same community")
        return " · ".join(parts)
    c["evidence"] = [ev(r) for r in c.itertuples()]
    c["label"] = "inferred"
    c["rules_status"] = "rules pending" if rules_pending else "rules applied"
    return c


def analyse(base: dict, p: dict, allowed: dict, alpha: float, weak_below: int, min_patients: int,
            candidates: bool = True) -> dict:
    """C4-02 steps 2-3 (backbone) and C4-03 for one set of thresholds (re-used by the sensitivity grid)."""
    dsp = disparity_filter(base["endo_gi"], alpha, bool(p["single_link_is_significant"]))
    bb = dsp[dsp["backbone"]].reset_index(drop=True)
    status = classify_endos(base["endos"], base["endo_gi"], bb, base["relevant"], min_patients, weak_below)
    gaps = status[status["status"].isin(["isolate", "weak"])].reset_index(drop=True)
    out = dict(disparity=dsp, backbone=bb, endo_status=status, gaps=gaps)
    if candidates:
        cand, excl, pending = suggest_partners(gaps, base["info"], base["links"], base["endo_gi"],
                                               sorted(set(bb["gi"])), base["community"], base["plan_mix"],
                                               base["plan_rules"], allowed, p)
        out.update(candidates=cand, candidates_excluded=excl, rules_pending=pending)
    return out
