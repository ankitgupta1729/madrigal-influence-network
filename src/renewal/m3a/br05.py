"""
br05.py -- BR-05: each doctor's primary HCO by claim share, with category and flags.

Rules (thresholds in config/tasks/m3a.yaml), applied to UNROUNDED shares:
  1  fewer than min_claims usable claims -> reference parent + uncertain; no reference parent -> unaffiliated + missing
  2  top share >= single_top and second share < multi_second -> single
  3  second share >= multi_second -> multi + shared
  4  top - second < near_tie_gap -> multi + shared
  5  otherwise -> single + uncertain (catch-all)
  6  exact tie for top -> the reference parent if it is among the tied HCOs, else the lowest HCO id (H2 before H10)
  final check: a claims-based primary different from the reference parent -> uncertain

br05_one()        one doctor, written exactly like the rules (the readable reference)
apply_br05()      every doctor at once, vectorised (what the pipeline runs); tests prove both agree
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from renewal.utils import hco_sort_key, hhi


def br05_one(claims: dict, ref: str, p: dict) -> dict:
    n = int(sum(claims.values()))
    r = dict(n_claims=n, primary_hco="", share_1=np.nan, share_2=np.nan, gap=np.nan, hhi=np.nan, category="",
             shared=False, missing=False, uncertain=False, reason="", method="")
    if n < p["min_claims"]:
        if ref:
            r.update(primary_hco=ref, category="single", uncertain=True, method="reference",
                     reason=f"Rule 1: {n} usable claims (< {p['min_claims']}), reference parent used")
        else:
            r.update(category="unaffiliated", missing=True, method="none",
                     reason=f"Rule 1: {n} usable claims and no reference parent")
        return r
    sh = sorted(((h, c / n) for h, c in claims.items() if c > 0), key=lambda x: (-x[1], hco_sort_key(x[0])))
    top = sh[0][1]
    tied = [h for h, s in sh if s == top]
    primary = (ref if ref in tied else sorted(tied, key=hco_sort_key)[0]) if len(tied) > 1 else tied[0]
    s1, s2 = float(top), float(sh[1][1]) if len(sh) > 1 else 0.0
    r.update(primary_hco=primary, share_1=s1, share_2=s2, gap=s1 - s2, hhi=hhi(s for _, s in sh), method="claims")
    if s2 >= p["multi_second"] or (s1 - s2) < p["near_tie_gap"]:
        r.update(category="multi", shared=True,
                 reason=f"Rule 3: second share >= {p['multi_second']:.0%}" if s2 >= p["multi_second"]
                 else "Rule 4: near-tie")
        if len(tied) > 1:
            r["reason"] += "; Rule 6: exact tie"
    elif s1 >= p["single_top"]:
        r.update(category="single", reason="Rule 2")
    else:
        r.update(category="single", uncertain=True, reason="Rule 5: catch-all (no clear majority)")
    if ref and primary != ref:
        r["uncertain"] = True
        r["reason"] += f"; differs from reference parent {ref}"
    return r


def apply_br05(counts: pd.DataFrame, doctors: pd.DataFrame, p: dict) -> pd.DataFrame:
    """counts: hcp_npi, hco_id, claims (usable claims per doctor and HCO).
    doctors: hcp_npi, reference_parent (every doctor in the reference table; "" when none).
    Returns one row per doctor with the same columns as br05_one plus hcp_npi and reference_parent."""
    d = doctors[["hcp_npi", "reference_parent"]].drop_duplicates("hcp_npi").copy()
    d["reference_parent"] = d["reference_parent"].fillna("")
    c = counts[counts["claims"] > 0].copy()
    c["n"] = c.groupby("hcp_npi")["claims"].transform("sum")
    c["share"] = c["claims"] / c["n"]
    k = c["hco_id"].map(hco_sort_key)
    c["_p"], c["_num"] = k.str[0], k.str[1]
    c = c.sort_values(["hcp_npi", "share", "_p", "_num"], ascending=[True, False, True, True])
    c["pos"] = c.groupby("hcp_npi").cumcount()
    g = c.groupby("hcp_npi")
    agg = pd.DataFrame({
        "n_claims": g["n"].first(),
        "share_1": g["share"].first(),
        "share_2": c[c["pos"] == 1].set_index("hcp_npi")["share"],
        "hhi": g["share"].apply(lambda s: float((s * s).sum())),
        "top_hco": g["hco_id"].first(),
    })
    agg["share_2"] = agg["share_2"].fillna(0.0)
    top = c.merge(agg["share_1"].rename("s1"), left_on="hcp_npi", right_index=True)
    tied = top[top["share"] == top["s1"]]
    n_tied = tied.groupby("hcp_npi").size()
    d = d.merge(agg, left_on="hcp_npi", right_index=True, how="left")
    d["n_claims"] = d["n_claims"].fillna(0).astype(int)
    d["n_tied"] = d["hcp_npi"].map(n_tied).fillna(0).astype(int)
    ref_in_tied = set(zip(tied["hcp_npi"], tied["hco_id"]))
    d["ref_tied"] = [(h, r) in ref_in_tied for h, r in zip(d["hcp_npi"], d["reference_parent"])]
    d["primary_hco"] = np.where((d["n_tied"] > 1) & d["ref_tied"], d["reference_parent"], d["top_hco"].fillna(""))
    d["gap"] = d["share_1"] - d["share_2"]

    rule1 = d["n_claims"] < p["min_claims"]
    has_ref = d["reference_parent"] != ""
    multi3 = d["share_2"] >= p["multi_second"]
    multi4 = d["gap"] < p["near_tie_gap"]
    single2 = d["share_1"] >= p["single_top"]
    out = pd.DataFrame({"hcp_npi": d["hcp_npi"], "reference_parent": d["reference_parent"], "n_claims": d["n_claims"]})
    out["primary_hco"] = np.where(rule1, np.where(has_ref, d["reference_parent"], ""), d["primary_hco"])
    for col in ("share_1", "share_2", "gap", "hhi"):
        out[col] = np.where(rule1, np.nan, d[col])
    out["category"] = np.select([rule1 & has_ref, rule1, multi3 | multi4, single2],
                                ["single", "unaffiliated", "multi", "single"], "single")
    out["shared"] = ~rule1 & (multi3 | multi4)
    out["missing"] = rule1 & ~has_ref
    mismatch = ~rule1 & has_ref & (out["primary_hco"] != d["reference_parent"])
    out["uncertain"] = (rule1 & has_ref) | (~rule1 & ~(multi3 | multi4) & ~single2) | mismatch
    out["method"] = np.select([rule1 & has_ref, rule1], ["reference", "none"], "claims")
    n_str = d["n_claims"].astype(str)
    reason = np.select(
        [rule1 & has_ref, rule1, multi3, multi4, single2],
        ["Rule 1: " + n_str + f" usable claims (< {p['min_claims']}), reference parent used",
         "Rule 1: " + n_str + " usable claims and no reference parent",
         f"Rule 3: second share >= {p['multi_second']:.0%}", "Rule 4: near-tie", "Rule 2"],
        "Rule 5: catch-all (no clear majority)")
    reason = pd.Series(reason, index=d.index)
    reason = reason.where(~((multi3 | multi4) & ~rule1 & (d["n_tied"] > 1)), reason + "; Rule 6: exact tie")
    reason = reason.where(~mismatch, reason + "; differs from reference parent " + d["reference_parent"])
    out["reason"] = reason.values
    return out.sort_values("hcp_npi").reset_index(drop=True)
