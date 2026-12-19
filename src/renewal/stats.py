"""
stats.py -- the statistical tests and uncertainty measures used across the renewal tasks.

Every function is small and checked in tests/test_stats.py against scipy or a textbook value.

  wilson_ci              confidence interval for a rate x / n (conversion, capture, match rates)
  poisson_ci             exact interval for a count (e.g. "starts per 100 tests")
  logrank_test           do two Kaplan-Meier curves differ? (M2a)
  two_by_two             chi-square / Fisher exact test for a 2 x 2 table (M2a groups, C2 peer exposure)
  mann_whitney           do two groups' values differ? (C2: testers vs non-testers centrality)
  bootstrap_ci           resampling interval for any statistic (M2a maturity, C3 rank stability)
  spearman               rank agreement between two orderings (C3 weight sets)
  modularity_permutation is a community split stronger than chance? (M3a, null model by edge shuffling)
  auc / precision_at_k   how good is a link-prediction score at finding links that appear later? (C4 back-test)
  kaplan_meier_counts    Kaplan-Meier from aggregated (day, events, censored) counts -- scales to any number of
                         patients because Spark aggregates first (M2a)
  logrank_counts         log-rank test from aggregated counts per group (M2a)
  token_set_ratio        fuzzy string similarity (same result as rapidfuzz.fuzz.token_set_ratio; no dependency) (C2)
  poisson_bootstrap_weights  per-unit Poisson(1) weights: the "Poisson bootstrap" used for big tables (M3a)
"""
from __future__ import annotations

import math

import numpy as np
import pandas as pd
from scipy import stats as st


def wilson_ci(x: int, n: int, conf: float = 0.95) -> tuple[float, float]:
    """Wilson score interval. Better than "p +/- 1.96 x sqrt(p(1-p)/n)" for small n or rates near 0 / 1."""
    if n == 0:
        return (float("nan"), float("nan"))
    z = st.norm.ppf(1 - (1 - conf) / 2)
    p = x / n
    den = 1 + z * z / n
    mid = (p + z * z / (2 * n)) / den
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / den
    return (max(0.0, mid - half), min(1.0, mid + half))


def poisson_ci(k: int, conf: float = 0.95) -> tuple[float, float]:
    """Exact (Garwood) interval for a Poisson count k, from the chi-square distribution."""
    a = 1 - conf
    lo = 0.0 if k == 0 else st.chi2.ppf(a / 2, 2 * k) / 2
    hi = st.chi2.ppf(1 - a / 2, 2 * (k + 1)) / 2
    return (float(lo), float(hi))


def kaplan_meier_counts(counts) -> pd.DataFrame:
    """Kaplan-Meier from a table with columns day, events, censored (one row per day; days need not be unique,
    they are summed). At each day: not-yet share *= (1 - events / still watched). Censored patients leave the
    'still watched' count without being an event; events on a day are processed before censorings that day."""
    import pandas as pd
    c = pd.DataFrame(counts).groupby("day", as_index=False)[["events", "censored"]].sum().sort_values("day")
    at_risk = int(c["events"].sum() + c["censored"].sum())
    rows, surv = [], 1.0
    for day, ev, ce in zip(c["day"], c["events"].astype(int), c["censored"].astype(int)):
        if ev:
            surv *= 1 - ev / at_risk
        rows.append(dict(day=float(day), at_risk=at_risk, events=ev, censored=ce, not_yet=surv, reached=1 - surv))
        at_risk -= ev + ce
    return pd.DataFrame(rows, columns=["day", "at_risk", "events", "censored", "not_yet", "reached"])


def kaplan_meier(durations, events) -> pd.DataFrame:
    """Kaplan-Meier from one row per patient (duration in days, 1 = event, 0 = censored)."""
    import pandas as pd
    d = pd.DataFrame({"day": np.asarray(durations, float), "e": np.asarray(events, int)})
    counts = d.groupby("day").agg(events=("e", "sum"), n=("e", "size")).reset_index()
    counts["censored"] = counts["n"] - counts["events"]
    return kaplan_meier_counts(counts[["day", "events", "censored"]])


def logrank_counts(counts) -> dict:
    """Log-rank test from a table with columns group (1 or 2), day, events, censored. At every event day:
    expected events in group 1 = (group-1 at risk / all at risk) x events; statistic = (O - E)^2 / Var, chi-square 1 df.
    Patients still at risk on a day include those whose event or censoring happens that day."""
    import pandas as pd
    c = pd.DataFrame(counts).groupby(["group", "day"], as_index=False)[["events", "censored"]].sum()
    days = np.sort(c.loc[c["events"] > 0, "day"].unique())
    tot = {g: c[c["group"] == g] for g in (1, 2)}
    o_minus_e, var = 0.0, 0.0
    for t in days:
        n1 = float(tot[1].loc[tot[1]["day"] >= t, ["events", "censored"]].to_numpy().sum())
        n2 = float(tot[2].loc[tot[2]["day"] >= t, ["events", "censored"]].to_numpy().sum())
        k1 = float(tot[1].loc[tot[1]["day"] == t, "events"].sum())
        k = k1 + float(tot[2].loc[tot[2]["day"] == t, "events"].sum())
        n = n1 + n2
        if n < 2:
            continue
        o_minus_e += k1 - k * n1 / n
        var += k * (n1 / n) * (n2 / n) * (n - k) / (n - 1)
    chi2 = o_minus_e ** 2 / var if var > 0 else 0.0
    return {"chi2": float(chi2), "p_value": float(st.chi2.sf(chi2, 1)), "observed_minus_expected": float(o_minus_e)}


def logrank_test(d1, e1, d2, e2) -> dict:
    """Log-rank test. At every event day: expected events in group 1 = (at risk in 1 / at risk overall) x events.
    Statistic = (observed - expected)^2 / variance, compared with a chi-square with 1 degree of freedom."""
    d1, e1, d2, e2 = map(np.asarray, (d1, e1, d2, e2))
    times = np.unique(np.concatenate([d1[e1 == 1], d2[e2 == 1]]))
    o_minus_e, var = 0.0, 0.0
    for t in times:
        n1, n2 = (d1 >= t).sum(), (d2 >= t).sum()
        k1 = ((d1 == t) & (e1 == 1)).sum()
        k = k1 + ((d2 == t) & (e2 == 1)).sum()
        n = n1 + n2
        if n < 2:
            continue
        o_minus_e += k1 - k * n1 / n
        var += k * (n1 / n) * (n2 / n) * (n - k) / (n - 1)
    chi2 = o_minus_e ** 2 / var if var > 0 else 0.0
    return {"chi2": float(chi2), "p_value": float(st.chi2.sf(chi2, 1)), "observed_minus_expected": float(o_minus_e)}


def two_by_two(a: int, b: int, c: int, d: int) -> dict:
    """Table [[a, b], [c, d]] = [[group 1 yes, group 1 no], [group 2 yes, group 2 no]].
    Chi-square (with Yates correction) when every expected cell >= 5, otherwise Fisher's exact test."""
    table = np.array([[a, b], [c, d]])
    if table.sum() == 0 or (table.sum(axis=1) == 0).any() or (table.sum(axis=0) == 0).any():
        return {"test": "none (empty row or column)", "p_value": float("nan"), "odds_ratio": float("nan")}
    expected = table.sum(1)[:, None] * table.sum(0)[None, :] / table.sum()
    odds = (a * d) / (b * c) if b * c else float("inf")
    if (expected >= 5).all():
        chi2, p, _, _ = st.chi2_contingency(table, correction=True)
        return {"test": "chi-square (Yates)", "statistic": float(chi2), "p_value": float(p), "odds_ratio": odds}
    _, p = st.fisher_exact(table)
    return {"test": "Fisher exact", "p_value": float(p), "odds_ratio": odds}


def mann_whitney(x, y) -> dict:
    """Mann-Whitney U: are values in x typically larger/smaller than in y? No normality assumption.
    Effect size: probability that a random x beats a random y (0.5 = no difference)."""
    x, y = np.asarray(x, float), np.asarray(y, float)
    u, p = st.mannwhitneyu(x, y, alternative="two-sided")
    return {"U": float(u), "p_value": float(p), "prob_x_greater": float(u / (len(x) * len(y)))}


def bootstrap_ci(values, stat=np.mean, n_boot: int = 2000, conf: float = 0.95, seed: int = 7) -> tuple[float, float]:
    """Percentile bootstrap: resample the units with replacement many times, recompute the statistic, take the
    middle 95% of the results."""
    v = np.asarray(values)
    if len(v) == 0:
        return (float("nan"), float("nan"))
    rng = np.random.default_rng(seed)
    boots = np.array([stat(v[rng.integers(0, len(v), len(v))]) for _ in range(n_boot)])
    a = (1 - conf) / 2
    return (float(np.quantile(boots, a)), float(np.quantile(boots, 1 - a)))


def spearman(a, b) -> float:
    r, _ = st.spearmanr(a, b)
    return float(r)


def modularity_permutation(edges: list, comm: dict, modularity_fn, n_perm: int = 500, seed: int = 11) -> dict:
    """Null model: keep every node's total link weight but rewire who links to whom (shuffle edge endpoints),
    compute Q for the SAME groups each time. p = share of shuffled networks with Q >= the real Q."""
    rng = np.random.default_rng(seed)
    q0 = modularity_fn(edges, comm)
    stubs = []
    for a, b, w in edges:
        stubs += [(a, w), (b, w)]
    qs = []
    for _ in range(n_perm):
        order = rng.permutation(len(stubs))
        sh = [stubs[i] for i in order]
        new = [(sh[2 * i][0], sh[2 * i + 1][0], (sh[2 * i][1] + sh[2 * i + 1][1]) / 2)
               for i in range(len(sh) // 2) if sh[2 * i][0] != sh[2 * i + 1][0]]
        qs.append(modularity_fn(new, comm) if new else 0.0)
    qs = np.array(qs)
    return {"Q": float(q0), "null_mean": float(qs.mean()), "null_sd": float(qs.std()),
            "p_value": float((1 + (qs >= q0).sum()) / (1 + n_perm))}


def auc(scores_pos, scores_neg) -> float:
    """Chance that a link that really appeared later scores higher than one that did not (ties count half)."""
    p, n = np.asarray(scores_pos, float), np.asarray(scores_neg, float)
    if len(p) == 0 or len(n) == 0:
        return float("nan")
    gt = (p[:, None] > n[None, :]).sum() + 0.5 * (p[:, None] == n[None, :]).sum()
    return float(gt / (len(p) * len(n)))


def precision_at_k(ranked_hits: list[bool], k: int) -> float:
    top = ranked_hits[:k]
    return float(sum(top) / len(top)) if top else float("nan")


def poisson_bootstrap_weights(n_units: int, n_boot: int, seed: int) -> np.ndarray:
    """(n_boot x n_units) matrix of Poisson(1) weights. Weighting every unit (patient) by an independent Poisson(1)
    count approximates resampling units with replacement, and it can be applied to any aggregated table with a
    single weighted sum -- no re-joining of the data per replicate."""
    rng = np.random.default_rng(seed)
    return rng.poisson(1.0, size=(n_boot, n_units))


# ------------------------------------------------------------------------------------------------- fuzzy matching
def _lcs_len(a: str, b: str) -> int:
    if not a or not b:
        return 0
    prev = [0] * (len(b) + 1)
    for ca in a:
        cur = [0]
        for j, cb in enumerate(b, 1):
            cur.append(prev[j - 1] + 1 if ca == cb else max(prev[j], cur[j - 1]))
        prev = cur
    return prev[-1]


def _indel_distance(a: str, b: str) -> int:
    """Insertions + deletions needed to turn a into b = len(a) + len(b) - 2 x longest common subsequence."""
    return len(a) + len(b) - 2 * _lcs_len(a, b)


def _norm(dist: int, lensum: int) -> float:
    return 100.0 if lensum == 0 else 100.0 - 100.0 * dist / lensum


def token_set_ratio(s1: str, s2: str) -> float:
    """Similarity 0-100 of two strings compared as SETS of words (order and repeats ignored).
    100 when one word set contains the other. Otherwise the best of three comparisons:
    (shared words + leftovers of 1) vs (shared + leftovers of 2), shared vs shared + leftovers of 1, and
    shared vs shared + leftovers of 2, each scored as 100 x (1 - indel distance / total length).
    Same algorithm and result as rapidfuzz.fuzz.token_set_ratio (checked in the tests)."""
    if not s1 or not s2:
        return 0.0
    a, b = set(s1.split()), set(s2.split())
    if not a or not b:
        return 0.0
    inter, ab, ba = a & b, a - b, b - a
    if inter and (not ab or not ba):
        return 100.0
    ab_j, ba_j = " ".join(sorted(ab)), " ".join(sorted(ba))
    sect_len = len(" ".join(sorted(inter)))
    sect_ab_len = sect_len + (sect_len != 0) + len(ab_j)
    sect_ba_len = sect_len + (sect_len != 0) + len(ba_j)
    result = _norm(_indel_distance(ab_j, ba_j), sect_ab_len + sect_ba_len)
    if not sect_len:
        return result
    sect_ab = _norm((sect_len != 0) + len(ab_j), sect_len + sect_ab_len)
    sect_ba = _norm((sect_len != 0) + len(ba_j), sect_len + sect_ba_len)
    return max(result, sect_ab, sect_ba)
