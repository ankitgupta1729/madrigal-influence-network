"""Graph algorithms: handbook worked examples and cross-checks against networkx."""
import networkx as nx
import numpy as np
import pandas as pd
import pytest

from renewal import graph as G
from renewal.utils import hhi, zscore


def test_pagerank_handbook_abc():
    """A->B (2), A->C (1), B<->C (1 each) gives A 0.05, B 0.479, C 0.471 (algorithms guide)."""
    pr = G.pagerank(["A", "B", "C"], [("A", "B", 2), ("A", "C", 1), ("B", "C", 1), ("C", "B", 1)])
    assert (round(pr["A"], 3), round(pr["B"], 3), round(pr["C"], 3)) == (0.05, 0.479, 0.471)


def test_pagerank_chain_doc_example():
    pr = G.pagerank(["A", "B", "C"], [("A", "B", 1), ("B", "C", 1)])
    assert pr["C"] > pr["B"] > pr["A"]


@pytest.mark.parametrize("seed", range(5))
def test_pagerank_matches_networkx(seed):
    rng = np.random.default_rng(seed)
    nodes = [f"n{i}" for i in range(15)]
    edges = {}
    for _ in range(40):
        a, b = rng.choice(nodes, 2, replace=False)
        edges[(a, b)] = float(rng.integers(1, 9))
    E = [(a, b, w) for (a, b), w in edges.items()]
    g = nx.DiGraph()
    g.add_nodes_from(nodes)
    g.add_weighted_edges_from(E)
    ref = nx.pagerank(g, alpha=0.85, tol=1e-14, max_iter=10000)
    mine = G.pagerank(nodes, E)
    assert max(abs(ref[u] - mine[u]) for u in nodes) < 1e-9
    pers = {nodes[0]: 1.0}
    ref_p = nx.pagerank(g, alpha=0.85, personalization=pers, tol=1e-14, max_iter=10000)
    mine_p = G.pagerank(nodes, E, personalization=pers)
    assert max(abs(ref_p[u] - mine_p[u]) for u in nodes) < 1e-8
    assert abs(sum(mine.values()) - 1) < 1e-12


HITS_EDGES = [("E1", "G1", 20), ("E2", "G1", 8), ("E2", "G2", 6), ("E3", "G1", 5), ("E3", "G3", 4), ("E4", "G2", 3),
              ("E1", "G2", 2)]


def test_hits_handbook_and_networkx():
    nodes = sorted({a for a, _, _ in HITS_EDGES} | {b for _, b, _ in HITS_EDGES})
    hub, auth = G.hits(nodes, HITS_EDGES)
    assert [round(auth[g], 3) for g in ("G1", "G2", "G3")] == [0.811, 0.156, 0.033]
    assert [round(hub[e], 3) for e in ("E1", "E2", "E3", "E4")] == [0.578, 0.259, 0.146, 0.016]
    g = nx.DiGraph()
    g.add_weighted_edges_from(HITS_EDGES)
    _, a2 = nx.hits(g)
    assert max(abs(auth[u] - a2[u]) for u in nodes) < 1e-8


def test_eigenvector_matches_networkx():
    g = nx.karate_club_graph()
    nodes = sorted(g.nodes())
    E = [(a, b, 1.0) for a, b in g.edges()]
    mine = G.eigenvector(nodes, E)
    ref = nx.eigenvector_centrality(g, max_iter=10000, tol=1e-14)
    tot = sum(ref.values())
    assert max(abs(mine[u] - ref[u] / tot) for u in nodes) < 1e-8


def test_per_component_adds_to_one_and_scales_by_weight():
    E = [("a", "x", 3.0), ("b", "x", 1.0), ("c", "y", 4.0)]
    hub, auth = G.per_component(G.hits, ["a", "b", "c", "x", "y"], E)
    assert abs(sum(auth.values()) - 1) < 1e-12
    assert auth["y"] == pytest.approx(0.5) and auth["x"] == pytest.approx(0.5)


def test_components():
    comps = G.components(["a", "b", "c", "d"], [("a", "b", 1), ("c", "d", 1)])
    assert sorted(sorted(c) for c in comps) == [["a", "b"], ["c", "d"]]


MOD_EDGES = [("H1", "H2", 7), ("H1", "H3", 1), ("H1", "H4", 6), ("H1", "H5", 2), ("H2", "H4", 2), ("H2", "H5", 1),
             ("H3", "H5", 8), ("H3", "H6", 3), ("H5", "H6", 6)]


def test_modularity_matches_networkx_and_m3a_guide():
    comm = {"H1": 1, "H2": 1, "H4": 1, "H3": 2, "H5": 2, "H6": 2}
    q = G.modularity(MOD_EDGES, comm)
    assert round(q, 3) == 0.387
    g = nx.Graph()
    g.add_weighted_edges_from(MOD_EDGES)
    assert q == pytest.approx(nx.community.modularity(g, [{"H1", "H2", "H4"}, {"H3", "H5", "H6"}]))


@pytest.mark.parametrize("method", ["leiden", "louvain"])
def test_communities_recover_the_two_groups(method):
    if method == "leiden" and not G.leiden_available():
        pytest.skip("leidenalg not installed")
    comm, used = G.communities(["H1", "H2", "H3", "H4", "H5", "H6"], MOD_EDGES, method=method, return_method=True)
    assert used == method
    assert comm["H1"] == comm["H2"] == comm["H4"] != comm["H3"] == comm["H5"] == comm["H6"]
    assert sorted(set(comm.values())) == [1, 2]


def test_hhi_and_zscore():
    assert hhi([0.7, 0.2, 0.1]) == pytest.approx(0.54)
    z = zscore(pd.Series([120, 80, 150, 60, 100]))
    assert round(z.iloc[1], 2) == -0.70
    assert (zscore(pd.Series([3, 3, 3])) == 0).all()
