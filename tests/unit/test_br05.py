"""BR-05 (docs/business-rules/BR-05-primary-hco.md): every rule, every boundary, vectorised == reference."""
import numpy as np
import pandas as pd
import pytest

from renewal.m3a.br05 import apply_br05, br05_one

P = {"min_claims": 5, "single_top": 0.60, "multi_second": 0.25, "near_tie_gap": 0.15}


def run_both(claims: dict, ref: str = ""):
    one = br05_one(claims, ref, P)
    counts = pd.DataFrame([dict(hcp_npi="D", hco_id=h, claims=c) for h, c in claims.items()],
                          columns=["hcp_npi", "hco_id", "claims"])
    vec = apply_br05(counts, pd.DataFrame({"hcp_npi": ["D"], "reference_parent": [ref]}), P).iloc[0]
    for k in ("primary_hco", "category", "shared", "missing", "uncertain", "reason", "method"):
        assert vec[k] == one[k], (k, vec[k], one[k])
    return one


@pytest.mark.parametrize("claims,ref,primary,category,shared,uncertain,rule", [
    ({"H1": 9, "H2": 1}, "H1", "H1", "single", False, False, "Rule 2"),                        # doc: Rao
    ({"H2": 6, "H3": 4}, "H2", "H2", "multi", True, False, "Rule 3"),                           # doc: Khan
    ({"H4": 5, "H5": 4, "H6": 3}, "H4", "H4", "multi", True, False, "Rule 3"),                  # doc: Lee
    ({"H7": 11, "H8": 4, "H9": 4, "H10": 1}, "H7", "H7", "single", False, True, "Rule 5"),      # doc: Diaz
    ({"H2": 3, "H10": 3}, "", "H2", "multi", True, False, "Rule 3"),                            # doc: Kim, natural sort
    ({"H2": 3, "H10": 3}, "H10", "H10", "multi", True, False, "Rule 3"),                        # tie -> reference
    ({"H3": 3}, "H3", "H3", "single", False, True, "Rule 1"),                                   # doc: Ng
    ({"H1": 35, "H2": 22, "H3": 22, "H4": 21}, "H1", "H1", "multi", True, False, "Rule 4"),     # near tie
    ({"H1": 149, "H2": 1}, "H2", "H1", "single", False, True, "Rule 2"),                        # differs from reference
])
def test_rules(claims, ref, primary, category, shared, uncertain, rule):
    r = run_both(claims, ref)
    assert (r["primary_hco"], r["category"], r["shared"], r["uncertain"]) == (primary, category, shared, uncertain)
    assert r["reason"].startswith(rule)


def test_rule1_without_reference_is_unaffiliated():
    r = run_both({"H1": 2}, "")
    assert r["category"] == "unaffiliated" and r["missing"] and r["primary_hco"] == ""


def test_rule3_text_follows_the_config():
    assert br05_one({"H1": 6, "H2": 4}, "", {**P, "multi_second": 0.3})["reason"].startswith("Rule 3: second share >= 30%")


@pytest.mark.parametrize("top,second,expect", [
    (600, 249, "single"),     # 60.0% / 24.9%: Rule 2
    (599, 250, "multi"),      # second share exactly 25%: Rule 3
    (5999, 4001, "multi"),    # second 40% -> Rule 3
])
def test_boundaries(top, second, expect):
    rest = 1000 - top - second if top + second <= 1000 else 0
    claims = {"H1": top, "H2": second}
    if rest > 0:
        claims["H3"] = rest
    assert run_both(claims, "H1")["category"] == expect


def test_unrounded_shares_decide():
    # 59.96% is NOT >= 60%: Rule 5 (catch-all), even though it rounds to 60.0%
    r = run_both({"H1": 1499, "H2": 600, "H3": 401}, "H1")
    assert r["reason"].startswith("Rule 5")


def test_vectorised_equals_reference_on_random_doctors():
    rng = np.random.default_rng(42)
    rows, refs, expected = [], [], {}
    for d in range(3000):
        k = int(rng.integers(1, 5))
        hcos = rng.choice([f"H{i}" for i in range(1, 13)], size=k, replace=False)
        claims = {h: int(rng.integers(0, 12)) for h in hcos}
        if rng.random() < 0.1:   # some exact ties
            first = hcos[0]
            claims = {h: claims[first] for h in hcos}
        ref = str(rng.choice(list(hcos) + ["", "H99"]))
        npi = f"D{d}"
        rows += [dict(hcp_npi=npi, hco_id=h, claims=c) for h, c in claims.items()]
        refs.append(dict(hcp_npi=npi, reference_parent=ref))
        expected[npi] = br05_one(claims, ref, P)
    out = apply_br05(pd.DataFrame(rows), pd.DataFrame(refs), P).set_index("hcp_npi")
    for npi, e in expected.items():
        got = out.loc[npi]
        for k in ("primary_hco", "category", "shared", "missing", "uncertain", "reason"):
            assert got[k] == e[k], (npi, k, got[k], e[k])
        for k in ("share_1", "share_2", "hhi"):
            assert (np.isnan(e[k]) and np.isnan(got[k])) or got[k] == pytest.approx(e[k]), (npi, k)
