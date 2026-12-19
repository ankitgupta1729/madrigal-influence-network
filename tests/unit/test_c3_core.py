"""C3 core (docs/methods/optimisation.md): composite, greedy coverage vs exhaustive, selection rules, swap check."""
import pandas as pd
import pytest

from renewal.c3 import core

W = {"demand": 0.30, "reach": 0.25, "conversion": 0.20, "overlap": -0.15, "access": 0.10}


def test_composite_handbook():
    t = pd.DataFrame(dict(site=["S1", "S2", "S3", "S4", "S5"], demand=[120, 80, 150, 60, 100],
                          reach=[.30, .45, .20, .10, .35], conversion=[12, 18, 10, 8, 15],
                          overlap=[.10, .05, .60, 0, .20], access=[70, 85, 60, 90, 75]))
    r = core.composite(t, W).set_index("site")
    assert [round(r.loc[s, "composite"], 2) for s in ("S2", "S5", "S1", "S3", "S4")] == [0.63, 0.24, 0.19, -0.29, -0.77]
    assert round(r.loc["S2", "z_demand"], 2) == -0.70


def test_zscore_doc_example():
    z = core.composite(pd.DataFrame({"demand": [10, 20, 30]}), {"demand": 1.0})["z_demand"]
    assert [round(x, 2) for x in z] == [-1.22, 0.0, 1.22]


def test_greedy_handbook_and_exhaustive():
    sets = {"S1": {"A", "B", "C"}, "S2": {"C", "D"}, "S3": {"A", "B", "E"}, "S4": {"D", "E", "F"}}
    val = dict(A=40, B=30, C=20, D=35, E=25, F=15)
    assert core.greedy_max_coverage(sets, val, 2) == (["S3", "S2"], 150.0)
    assert core.best_coverage(sets, val, 2) == (("S1", "S4"), 165.0)
    assert core.jaccard({"A", "B", "C"}, {"A", "B", "E"}) == 0.5


def test_greedy_ties_go_to_the_lowest_id():
    assert core.greedy_max_coverage({"H10": {"a"}, "H2": {"b"}}, {"a": 1, "b": 1}, 1)[0] == ["H2"]


def _sites():
    f = pd.DataFrame({"hco_id": ["H1", "H2", "H3", "H4"], "eligible": [True, True, True, False],
                      "demand": [25.0, 20.0, 8.0, 99.0], "reach": [0.0, 0.0, 0.0, 0.0], "conversion": [0.1, 0.1, 0.1, 0.1],
                      "overlap": [0.0, 0.0, 0.0, 0.0], "access": [1.0, 1.0, 1.0, 1.0], "community": [1, 1, 2, 1]})
    catch = {"H1": {"A", "B", "C"}, "H2": {"B", "C"}, "H3": {"D"}, "H4": {"A"}}
    dem = pd.Series({"A": 5.0, "B": 10.0, "C": 10.0, "D": 8.0})
    return f, catch, dem


def test_select_doc_example_uncovered_demand():
    f, catch, dem = _sites()
    _, rounds, bench, covered = core.select(f, catch, dem, W, n_pick=2, n_bench=2, max_per_comm=2, min_new_demand=1)
    assert list(rounds["hco_id"]) == ["H1", "H3"]          # H2 adds nothing new after H1
    assert list(rounds["uncovered_demand_added"]) == [25.0, 8.0]
    assert list(bench["hco_id"]) == ["H2"] and "H4" not in set(rounds["hco_id"]) | set(bench["hco_id"])
    assert covered == {"A", "B", "C", "D"}


def test_select_stops_when_no_new_demand_and_respects_the_cap():
    f, catch, dem = _sites()
    _, rounds, _, _ = core.select(f, catch, dem, W, n_pick=3, n_bench=2, max_per_comm=2, min_new_demand=1)
    assert len(rounds) == 2                                  # third slot: nobody adds new demand
    _, rounds, _, _ = core.select(f, catch, dem, W, n_pick=3, n_bench=2, max_per_comm=1, min_new_demand=0)
    assert rounds.groupby("community").size().max() == 1


def test_swap_check_reports_only_improvements():
    catch = {"S1": {"A"}, "S2": {"B", "C"}}
    dem = pd.Series({"A": 1.0, "B": 5.0, "C": 5.0})
    s = core.swap_check(["S1"], ["S2"], catch, dem)
    assert list(zip(s["remove"], s["add"], s["coverage_gain"])) == [("S1", "S2", 9.0)]
    assert core.swap_check(["S2"], ["S1"], catch, dem).empty


def test_reweight_keeps_absolute_sum_one():
    alt = core.reweight(W, "overlap", 0.10)
    assert alt["overlap"] < 0 and sum(abs(v) for v in alt.values()) == pytest.approx(1.0)
    assert alt["overlap"] == pytest.approx(-0.25 / 1.10)


def test_catchments():
    hcos = pd.DataFrame({"hco_id": ["H1"], "latitude": [42.0], "longitude": [-71.0]})
    areas = pd.DataFrame({"area_id": ["near", "far"], "latitude": [42.05, 43.0], "longitude": [-71.0, -71.0]})
    assert core.catchments(hcos, areas, 15) == {"H1": {"near"}}
