"""C4 core (docs/tasks/c4.md, docs/methods/graph-algorithms.md): plan rules, disparity filter, endo status, link
prediction (vectorised) with the handbook numbers, plan coverage."""
import math

import pandas as pd
import pytest

from renewal.c4 import core

ALLOWED = {"Any specialist": ["GI", "HEP", "APP_GI", "APP_HEP"], "GI or hepatologist prescribes": ["GI", "HEP"],
           "Hepatologist prescribes": ["HEP"]}
P = {"weights": {"adamic_adar": 0.35, "jaccard": 0.15, "same_hco": 0.20, "same_community": 0.15, "distance": 0.15},
     "max_distance_km": 100, "min_common_contacts": 1, "top_k": 3, "apply_plan_rules": True, "plan_min_coverage": 0.5,
     "confidence": {"high_min_contacts": 3, "medium_min_contacts": 2}, "evidence_contacts_listed": 10,
     "single_link_is_significant": False, "damping": 0.85}


def test_effective_plan_rules():
    r = pd.DataFrame({"plan": ["A", "A", "B"], "region": ["NE", "NE", "NE"],
                      "requirement": ["Any specialist", "Hepatologist prescribes", "Any specialist"],
                      "effective_from": ["2025-01-01", "2026-07-01", "2027-01-01"],
                      "effective_to": ["2026-06-30", "", ""]})
    out = core.effective_plan_rules(r, "2026-11-30", ALLOWED)
    assert list(out["in_force"]) == [False, True, False]
    with pytest.raises(ValueError, match="no allowed_specialties"):
        core.effective_plan_rules(r.assign(requirement="Cardiologist"), "2026-11-30", ALLOWED)
    with pytest.raises(ValueError, match="overlapping"):
        core.effective_plan_rules(r.assign(effective_to=""), "2027-02-01", ALLOWED)


def test_disparity_handbook():
    eg = pd.DataFrame({"endo": ["E1"] * 4, "gi": ["G1", "G2", "G3", "G4"], "shared": [20, 3, 2, 1]})
    d = core.disparity_filter(eg, 0.05).set_index("gi")
    assert [round(d.loc[g, "alpha_endo"], 3) for g in ("G1", "G2", "G3", "G4")] == [0.012, 0.692, 0.787, 0.889]
    assert list(d["backbone"]) == [True, False, False, False]


def test_disparity_doc_example():
    eg = pd.DataFrame({"endo": ["E"] * 5, "gi": [f"G{i}" for i in range(5)], "shared": [12, 2, 2, 2, 2]})
    d = core.disparity_filter(eg, 0.05).set_index("gi")
    assert d.loc["G0", "alpha_endo"] == pytest.approx(0.4 ** 4) and d.loc["G0", "backbone"]
    assert d.loc["G1", "alpha_endo"] == pytest.approx(0.9 ** 4)


def test_single_link_rules():
    eg = pd.DataFrame({"endo": ["E1", "E1", "E2"], "gi": ["G1", "G9", "G5"], "shared": [15, 2, 4]})
    d = core.disparity_filter(eg, 0.05).set_index(["endo", "gi"])
    assert not d.loc[("E1", "G9"), "backbone"]
    assert d.loc[("E2", "G5"), "backbone"]
    assert core.disparity_filter(eg, 0.05, single_is_significant=True).set_index(["endo", "gi"]).loc[("E1", "G9"),
                                                                                                     "backbone"]


def test_classify_endos():
    endos = pd.DataFrame({"hcp_npi": ["E1", "E2", "E3", "E4"]})
    eg = pd.DataFrame({"endo": ["E1", "E2"], "gi": ["G1", "G2"], "shared": [5, 2]})
    rel = pd.Series({"E1": 30, "E2": 25, "E3": 40, "E4": 5})
    st = core.classify_endos(endos, eg, eg, rel, 20, 3).set_index("hcp_npi")["status"]
    assert st.to_dict() == {"E1": "partnered", "E2": "weak", "E3": "isolate", "E4": "low_volume"}


def _handbook():
    ids = ["E5", "G1", "G2", "G3", "P1", "P2", "P3", "P4", "X1", "Z1"]
    info = pd.DataFrame({"hcp_npi": ids, "full_name": ids, "madrigal_specialty": ["ENDO", "GI", "GI", "HEP"] + ["PCP_IM"] * 6,
                         "region": "Northeast", "latitude": 42.0, "longitude": -71.0,
                         "primary_hco": ["H1", "H1", "H2", "H3"] + [""] * 6}).set_index("hcp_npi", drop=False)
    pairs = [("E5", "P1"), ("E5", "P2"), ("E5", "P3"), ("G1", "P1"), ("G1", "P2"), ("G1", "P4"), ("G2", "P3"),
             ("G2", "X1"), ("G3", "P2"), ("P1", "Z1")]
    links = pd.DataFrame([dict(hcp_a=min(a, b), hcp_b=max(a, b), shared=3) for a, b in pairs])
    return info, links


def test_link_prediction_handbook():
    info, links = _handbook()
    rules = pd.DataFrame(columns=["plan", "region", "requirement", "in_force"])
    cand, excl, pending = core.suggest_partners(pd.DataFrame({"hcp_npi": ["E5"]}), info, links,
                                                pd.DataFrame(columns=["endo", "gi"]), ["G1", "G2", "G3"],
                                                {u: 1 for u in info.index}, pd.DataFrame(columns=["hcp_npi", "payer_plan", "share"]),
                                                rules, ALLOWED, P)
    cand = core.describe_candidates(cand, info, links, P, pending)
    c = cand.set_index("gi_npi")
    assert list(cand["gi_npi"]) == ["G1", "G2", "G3"] and pending and list(cand["rank"]) == [1, 2, 3]
    assert [round(c.loc[g, "jaccard"], 2) for g in ("G1", "G2", "G3")] == [0.5, 0.25, 0.33]
    assert [round(c.loc[g, "adamic_adar"], 2) for g in ("G1", "G2", "G3")] == [1.82, 1.44, 0.91]
    assert bool(c.loc["G1", "same_hco"]) and (cand["label"] == "inferred").all()
    assert c.loc["G1", "common_contact_npis"] == "P1 P2" and "2 shared contacts" in c.loc["G1", "evidence"]
    assert c.loc["G1", "score"] == pytest.approx(sum(c.loc["G1", f"c_{k}"] for k in
                                                     ("adamic_adar", "jaccard", "same_hco", "same_community", "distance")))


def test_adamic_adar_doc_example():
    assert 1 / math.log(3) + 1 / math.log(20) == pytest.approx(1.244, abs=1e-3)


def test_link_prediction_skips_linked_far_and_contactless_pairs():
    info, links = _handbook()
    info.loc["G3", ["latitude", "longitude"]] = [45.0, -60.0]       # > 100 km away
    eg = pd.DataFrame({"endo": ["E5"], "gi": ["G2"]})                # already linked
    cand, _, _ = core.suggest_partners(pd.DataFrame({"hcp_npi": ["E5"]}), info, links, eg, ["G1", "G2", "G3"], {},
                                       pd.DataFrame(columns=["hcp_npi", "payer_plan", "share"]),
                                       pd.DataFrame(columns=["plan", "region", "requirement", "in_force"]), ALLOWED, P)
    assert list(cand["gi_npi"]) == ["G1"]


def test_plan_coverage_filters_candidates():
    info, links = _handbook()
    mix = pd.DataFrame({"hcp_npi": ["E5", "E5"], "payer_plan": ["PlanA", "PlanB"], "patients": [6, 4], "share": [0.6, 0.4]})
    rules = pd.DataFrame({"plan": ["PlanA"], "region": ["Northeast"], "requirement": ["Hepatologist prescribes"],
                          "in_force": [True]})
    cand, excl, pending = core.suggest_partners(pd.DataFrame({"hcp_npi": ["E5"]}), info, links,
                                                pd.DataFrame(columns=["endo", "gi"]), ["G1", "G2", "G3"], {}, mix,
                                                rules, ALLOWED, P)
    assert not pending
    assert list(cand["gi_npi"]) == ["G3"] and cand["plan_coverage"].iloc[0] == pytest.approx(1.0)
    assert set(excl["gi_npi"]) == {"G1", "G2"} and excl["plan_coverage"].iloc[0] == pytest.approx(0.4)
    assert "PlanA: Hepatologist prescribes" in excl["plan_note"].iloc[0] and "PlanB: no rule" in excl["plan_note"].iloc[0]


def test_endo_gi_links_orients_pairs():
    links = pd.DataFrame({"hcp_a": ["A", "B", "C"], "hcp_b": ["G", "E", "D"], "shared": [3, 4, 1], "a_first": [2, 1, 0],
                          "b_first": [1, 3, 1], "same_day": [0, 0, 0], "first_seen": ["2026-01-01"] * 3,
                          "last_seen": ["2026-02-01"] * 3})
    group = pd.Series({"A": "ENDO", "G": "GIHEP", "B": "GIHEP", "E": "ENDO", "C": "OTHER", "D": "ENDO"})
    eg = core.endo_gi_links(links, group)
    assert list(zip(eg["endo"], eg["gi"], eg["endo_first"], eg["gi_first"])) == [("A", "G", 2, 1), ("E", "B", 3, 1)]
