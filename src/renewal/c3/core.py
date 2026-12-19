"""
C3 core: the placement engine in pandas / numpy (the inputs are one row per HCO and one row per area: small).

  composite           z-score every factor across the eligible sites, composite = sum(weight x z)
  greedy_max_coverage the textbook greedy algorithm for maximum coverage (1 - 1/e guarantee)
  best_coverage       exhaustive answer, only for small examples and tests
  catchments          areas within catchment_km of each HCO (stand-in for a drive-time isochrone)
  select              round-by-round greedy pick: demand is re-scored as UNCOVERED demand each round, the other
                      factors keep their z-scores; community cap; min_new_demand; bench = best remaining
  swap_check          would swapping one pick for one bench site cover more demand? (reported, not applied)
  reweight            +/- step on one weight, then rescale so the absolute weights add up to 1 again
"""
from __future__ import annotations

import itertools

import numpy as np
import pandas as pd

from renewal.utils import haversine_km, hco_sort_key, zscore

FACTORS = ["demand", "reach", "conversion", "overlap", "access"]


def composite(df: pd.DataFrame, weights: dict) -> pd.DataFrame:
    """z = (value - mean) / sd for each factor across the sites (population sd), composite = sum(weight x z).
    A negative weight (overlap) turns a high value into a penalty."""
    out = df.copy()
    for f in weights:
        out[f"z_{f}"] = zscore(out[f])
        out[f"c_{f}"] = weights[f] * out[f"z_{f}"]
    out["composite"] = out[[f"c_{f}" for f in weights]].sum(axis=1)
    return out


def greedy_max_coverage(sets: dict, value: dict, k: int) -> tuple[list, float]:
    """Pick k sets one at a time, each time the one adding the most NOT-yet-covered value. Ties: smallest id."""
    covered, picks = set(), []
    for _ in range(min(k, len(sets))):
        best = max(sorted(sets, key=hco_sort_key),
                   key=lambda s: sum(value[a] for a in sets[s] - covered))
        picks.append(best)
        covered |= sets[best]
    return picks, float(sum(value[a] for a in covered))


def best_coverage(sets: dict, value: dict, k: int) -> tuple[tuple, float]:
    """Exact answer by trying every combination (only for small examples and tests)."""
    best = max(itertools.combinations(sorted(sets), k),
               key=lambda c: sum(value[a] for a in set().union(*(sets[s] for s in c))))
    return best, float(sum(value[a] for a in set().union(*(sets[s] for s in best))))


def jaccard(a: set, b: set) -> float:
    return len(a & b) / len(a | b) if a | b else 0.0


def catchments(hcos: pd.DataFrame, areas: pd.DataFrame, km: float) -> dict[str, set]:
    lat = areas["latitude"].astype(float).to_numpy()
    lon = areas["longitude"].astype(float).to_numpy()
    ids = areas["area_id"].to_numpy()
    return {h.hco_id: set(ids[haversine_km(float(h.latitude), float(h.longitude), lat, lon) <= km])
            for h in hcos.itertuples()}


def reweight(weights: dict, factor: str, step: float) -> dict:
    """Moves one weight `step` further from zero, then rescales so the absolute weights add up to 1."""
    alt = dict(weights)
    alt[factor] = alt[factor] + (step if alt[factor] > 0 else -step)
    tot = sum(abs(v) for v in alt.values())
    return {k: v / tot for k, v in alt.items()}


def select(f: pd.DataFrame, catch: dict, demand_area: pd.Series, weights: dict, n_pick: int, n_bench: int,
           max_per_comm: int, min_new_demand: float = 0.0):
    """Round by round: recompute 'demand' as UNCOVERED demand (areas already served by this cycle's picks count 0),
    keep the other factors' z-scores fixed, pick the highest composite subject to the community cap.
    A site that would add less than min_new_demand is never picked (it can still be bench).
    Ties: higher uncovered demand, then the lowest HCO id. Returns (ranked, rounds, bench, covered areas)."""
    el = f[f["eligible"]].reset_index(drop=True)
    base = composite(el, weights)
    mu, sd = el["demand"].mean(), el["demand"].std(ddof=0) or 1.0
    other = base[[f"c_{x}" for x in weights if x != "demand"]].sum(axis=1).to_numpy()
    order = {h: i for i, h in enumerate(sorted(el["hco_id"], key=hco_sort_key))}
    dem = demand_area.to_dict()

    def uncovered(h, covered):
        return float(sum(dem.get(a, 0) for a in catch[h] - covered))

    covered, per_comm, rounds = set(), {}, []
    remaining = set(el["hco_id"])
    comm = dict(zip(el["hco_id"], el["community"].astype(int)))
    for r in range(1, n_pick + 1):
        best = None
        for i, h in enumerate(el["hco_id"]):
            if h not in remaining or per_comm.get(comm[h], 0) >= max_per_comm:
                continue
            unc = uncovered(h, covered)
            if unc < min_new_demand:
                continue
            score = weights["demand"] * (unc - mu) / sd + other[i]
            key = (score, unc, -order[h])
            if best is None or key > best[0]:
                best = (key, h, unc, score)
        if best is None:
            break
        _, h, unc, score = best
        remaining.discard(h)
        per_comm[comm[h]] = per_comm.get(comm[h], 0) + 1
        covered |= catch[h]
        rounds.append(dict(round=r, hco_id=h, uncovered_demand_added=unc, score_at_pick=score, community=comm[h]))
    final = [(weights["demand"] * (uncovered(h, covered) - mu) / sd + other[i], -order[h], h, uncovered(h, covered))
             for i, h in enumerate(el["hco_id"]) if h in remaining]
    bench = [dict(bench_rank=j + 1, hco_id=h, uncovered_demand=u, score_after_picks=s)
             for j, (s, _, h, u) in enumerate(sorted(final, reverse=True)[:n_bench])]
    rounds = pd.DataFrame(rounds, columns=["round", "hco_id", "uncovered_demand_added", "score_at_pick", "community"])
    bench = pd.DataFrame(bench, columns=["bench_rank", "hco_id", "uncovered_demand", "score_after_picks"])
    return base, rounds, bench, covered


def swap_check(picks: list, bench: list, catch: dict, demand_area: pd.Series) -> pd.DataFrame:
    """Would replacing one pick by one bench site cover more demand? Reported for the business, not applied."""
    dem = demand_area.to_dict()

    def cov(sites):
        return float(sum(dem.get(a, 0) for a in set().union(*(catch[s] for s in sites)))) if sites else 0.0
    base = cov(picks)
    rows = []
    for p in picks:
        for b in bench:
            gain = cov([x for x in picks if x != p] + [b]) - base
            if gain > 1e-9:
                rows.append(dict(remove=p, add=b, coverage_gain=gain))
    return (pd.DataFrame(rows, columns=["remove", "add", "coverage_gain"])
            .sort_values(["coverage_gain", "remove", "add"], ascending=[False, True, True]).reset_index(drop=True))


def pick_stability(f: pd.DataFrame, catch: dict, dem: pd.Series, weights: dict, p: dict) -> pd.DataFrame:
    """Demand counts are noisy. Redraw each area's count from Poisson(observed), re-run the whole selection
    `bootstrap_runs` times, and record how often each eligible site is picked."""
    rng = np.random.default_rng(int(p["bootstrap_seed"]))
    counts: dict = {}
    runs = int(p["bootstrap_runs"])
    hcos = list(f["hco_id"])
    for _ in range(runs):
        noisy = pd.Series(rng.poisson(dem.to_numpy()), index=dem.index).astype(float)
        nd = noisy.to_dict()
        f2 = f.copy()
        f2["demand"] = [float(sum(nd.get(a, 0) for a in catch[h])) for h in hcos]
        _, rr, _, _ = select(f2, catch, noisy, weights, int(p["n_pick"]), int(p["n_bench"]),
                             int(p["max_per_community"]), float(p["min_new_demand"]))
        for h in rr["hco_id"]:
            counts[h] = counts.get(h, 0) + 1
    return counts
