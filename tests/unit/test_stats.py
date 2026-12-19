"""Statistics: known values, documented examples, and cross-checks against scipy / lifelines / rapidfuzz."""
import math
import random

import numpy as np
import pandas as pd
import pytest

from renewal import graph as G
from renewal import stats as S


def test_wilson_known_values_and_doc_example():
    assert tuple(round(x, 4) for x in S.wilson_ci(5, 10)) == (0.2366, 0.7634)
    assert tuple(round(x, 3) for x in S.wilson_ci(8, 10)) == (0.49, 0.943)          # docs/methods/statistics.md
    assert S.wilson_ci(0, 20)[0] == 0.0 and S.wilson_ci(20, 20)[1] == 1.0
    assert all(math.isnan(x) for x in S.wilson_ci(0, 0))


def test_poisson_known_values_and_doc_example():
    assert S.poisson_ci(0)[1] == pytest.approx(3.689, abs=1e-3)
    assert tuple(round(x, 2) for x in S.poisson_ci(10)) == (4.80, 18.39)
    lo, hi = S.poisson_ci(3)
    assert (round(lo / 40 * 100, 1), round(hi / 40 * 100, 1)) == (1.5, 21.9)       # 3 starts per 40 tests


def test_kaplan_meier_handbook():
    km = S.kaplan_meier([20, 35, 35, 50, 60, 80, 90, 120, 150, 180], [1, 1, 0, 1, 0, 1, 0, 1, 0, 0])
    r = km.set_index("day")
    assert [round(r.loc[d, "not_yet"], 3) for d in (20, 35, 50, 80, 120)] == [0.9, 0.8, 0.686, 0.549, 0.366]
    assert r.loc[50, "at_risk"] == 7


def test_kaplan_meier_matches_lifelines_and_counts_version():
    from lifelines import KaplanMeierFitter
    rng = np.random.default_rng(1)
    d, e = rng.integers(1, 200, 300), (rng.random(300) < 0.6).astype(int)
    mine = S.kaplan_meier(d, e).set_index("day")["not_yet"]
    ref = KaplanMeierFitter().fit(d, e).survival_function_["KM_estimate"]
    assert max(abs(mine[t] - ref[t]) for t in mine.index) < 1e-12
    counts = (pd.DataFrame({"day": d, "e": e}).groupby("day")["e"].agg(events="sum", n="size").reset_index()
              .assign(censored=lambda x: x["n"] - x["events"])[["day", "events", "censored"]])
    by_counts = S.kaplan_meier_counts(counts).set_index("day")["not_yet"]
    assert max(abs(by_counts[t] - mine[t]) for t in mine.index) < 1e-12


def test_logrank_matches_lifelines_both_versions():
    from lifelines.statistics import logrank_test as ll
    rng = np.random.default_rng(3)
    d1, d2 = rng.exponential(50, 80).round(), rng.exponential(80, 90).round()
    e1, e2 = (rng.random(80) < 0.7).astype(int), (rng.random(90) < 0.7).astype(int)
    mine = S.logrank_test(d1, e1, d2, e2)
    ref = ll(d1, d2, event_observed_A=e1, event_observed_B=e2)
    assert mine["chi2"] == pytest.approx(ref.test_statistic, rel=1e-6)
    assert mine["p_value"] == pytest.approx(ref.p_value, rel=1e-6)
    rows = [dict(group=g, day=t, events=int(ev), censored=int(1 - ev))
            for g, dd, ee in ((1, d1, e1), (2, d2, e2)) for t, ev in zip(dd, ee)]
    counts = pd.DataFrame(rows).groupby(["group", "day"], as_index=False)[["events", "censored"]].sum()
    assert S.logrank_counts(counts)["chi2"] == pytest.approx(ref.test_statistic, rel=1e-6)


def test_two_by_two_picks_the_right_test():
    assert S.two_by_two(30, 70, 20, 80)["test"].startswith("chi-square")
    f = S.two_by_two(3, 1, 0, 4)
    assert f["test"] == "Fisher exact" and f["p_value"] == pytest.approx(0.142857, rel=1e-4)


def test_mann_whitney_matches_scipy_and_auc():
    from scipy.stats import mannwhitneyu
    x, y = [5, 6, 7, 8, 2.5], [1, 2, 6, 3]
    r = S.mann_whitney(x, y)
    ref = mannwhitneyu(x, y, alternative="two-sided")
    assert r["U"] == pytest.approx(ref.statistic) and r["p_value"] == pytest.approx(ref.pvalue)
    assert r["prob_x_greater"] == pytest.approx(S.auc(x, y))
    assert S.auc([1, 1], [1, 1]) == 0.5


def test_bootstrap_contains_mean_and_is_reproducible():
    v = np.arange(100)
    lo, hi = S.bootstrap_ci(v)
    assert lo < 49.5 < hi and S.bootstrap_ci(v) == (lo, hi)


def test_poisson_bootstrap_weights():
    w = S.poisson_bootstrap_weights(2000, 50, seed=1)
    assert w.shape == (50, 2000) and abs(w.mean() - 1) < 0.02 and (w >= 0).all()
    assert (S.poisson_bootstrap_weights(10, 3, 1) == S.poisson_bootstrap_weights(10, 3, 1)).all()


def test_spearman():
    assert S.spearman([1, 2, 3, 4], [10, 20, 30, 40]) == pytest.approx(1.0)
    assert S.spearman([1, 2, 3, 4], [4, 3, 2, 1]) == pytest.approx(-1.0)


def test_modularity_permutation_finds_real_structure():
    E = [("a", "b", 5), ("b", "c", 5), ("a", "c", 5), ("x", "y", 5), ("y", "z", 5), ("x", "z", 5), ("c", "x", 1)]
    comm = {"a": 1, "b": 1, "c": 1, "x": 2, "y": 2, "z": 2}
    r = S.modularity_permutation(E, comm, G.modularity, n_perm=300)
    assert r["Q"] > r["null_mean"] + 2 * r["null_sd"] and r["p_value"] < 0.05


def test_precision_at_k():
    assert S.precision_at_k([True, False, True, True], 3) == pytest.approx(2 / 3)


def test_token_set_ratio_equals_rapidfuzz():
    from rapidfuzz import fuzz
    rnd = random.Random(7)
    words = ["lakeside", "gi", "associates", "main", "street", "12", "center", "medical", "river", "road", "clinic",
             "north", "liver", "institute", "1", "suite", "200", "health", "university", "hospital"]
    for _ in range(2000):
        a = " ".join(rnd.choice(words) for _ in range(rnd.randint(0, 6)))
        b = " ".join(rnd.choice(words) for _ in range(rnd.randint(0, 6)))
        assert S.token_set_ratio(a, b) == pytest.approx(fuzz.token_set_ratio(a, b), abs=1e-9), (a, b)
    assert S.token_set_ratio("lakeside gi associates", "lakeside gi") == 100
