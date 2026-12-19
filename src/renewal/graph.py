"""
graph.py -- network algorithms, written as explicit power iterations so every number can be followed by hand and
checked against networkx (tests/unit/test_graph.py).

  pagerank      weighted PageRank, optionally personalised (always jump back to the start node[s])
  hits          hubs and authorities for ONE connected group
  eigenvector   eigenvector centrality of ONE connected undirected group, via x <- (A + I) x
  per_component runs HITS / eigenvector per connected group and scales by the group's share of link weight
  communities   Leiden (python-igraph + leidenalg) with a Louvain (networkx) fallback; stable numbering
  modularity    Q of a partition on an undirected weighted graph

Edges are (from, to, weight) tuples. Node lists are sorted by the callers so results never depend on input order.
"""
from __future__ import annotations

import logging
from collections.abc import Iterable

import numpy as np

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------------------------------------------------

Edge = tuple  # (from, to, weight)


def pagerank(nodes: list, edges: list, d: float = 0.85, personalization: dict | None = None,
             tol: float = 1e-12, max_iter: int = 10000) -> dict:
    """Weighted PageRank. With probability d a walker follows an arrow out of its node (chosen in proportion to the
    arrow weights); otherwise it jumps. Plain PageRank jumps to any node; PERSONALISED PageRank always jumps back to
    the chosen start node(s). A node with no arrows out ("dangling") hands its score to the jump distribution.
    Self-loops are allowed in `edges` only if the caller wants them; the tasks remove them first."""
    n = len(nodes)
    if n == 0:
        return {}
    idx = {u: i for i, u in enumerate(nodes)}
    jump = np.full(n, 1.0 / n)
    if personalization:
        jump = np.array([personalization.get(u, 0.0) for u in nodes], dtype=float)
        jump = jump / jump.sum()
    out_w = np.zeros(n)
    src = np.array([idx[a] for a, _, _ in edges], dtype=int)
    dst = np.array([idx[b] for _, b, _ in edges], dtype=int)
    w = np.array([float(x) for _, _, x in edges])
    np.add.at(out_w, src, w)
    dangling = out_w == 0
    x = jump.copy() if personalization else np.full(n, 1.0 / n)
    for _ in range(max_iter):
        new = np.zeros(n)
        if len(src):
            np.add.at(new, dst, x[src] * w / out_w[src])
        new = d * (new + x[dangling].sum() * jump) + (1 - d) * jump
        if np.abs(new - x).sum() < tol * n:
            x = new
            break
        x = new
    return {u: float(x[i]) for u, i in idx.items()}


def components(nodes: list, edges: list) -> list[list]:
    """Connected groups, ignoring direction. Returned sorted so the output never depends on input order."""
    parent = {u: u for u in nodes}

    def find(u):
        while parent[u] != u:
            parent[u] = parent[parent[u]]
            u = parent[u]
        return u
    for a, b, _ in edges:
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[max(ra, rb)] = min(ra, rb)
    groups: dict = {}
    for u in nodes:
        groups.setdefault(find(u), []).append(u)
    return [sorted(g) for g in sorted(groups.values(), key=lambda g: min(g))]


def hits(nodes: list, edges: list, tol: float = 1e-12, max_iter: int = 10000) -> tuple[dict, dict]:
    """HITS for ONE connected group. authority = sum of the hub scores of those pointing at you (weighted);
    hub = sum of the authority scores of those you point at. Repeat until stable; each scaled to add up to 1."""
    idx = {u: i for i, u in enumerate(nodes)}
    n = len(nodes)
    A = np.zeros((n, n))
    for a, b, w in edges:
        A[idx[a], idx[b]] += w
    h, a = np.full(n, 1.0 / n), np.zeros(n)
    for _ in range(max_iter):
        a_new = A.T @ h
        a_new = a_new / a_new.sum() if a_new.sum() > 0 else a_new
        h_new = A @ a_new
        h_new = h_new / h_new.sum() if h_new.sum() > 0 else h_new
        done = np.abs(h_new - h).sum() < tol and np.abs(a_new - a).sum() < tol
        h, a = h_new, a_new
        if done:
            break
    return {u: float(h[i]) for u, i in idx.items()}, {u: float(a[i]) for u, i in idx.items()}


def eigenvector(nodes: list, edges: list, tol: float = 1e-12, max_iter: int = 10000) -> dict:
    """Eigenvector centrality of ONE connected group, links treated as two-way (A + A^T): you matter when your
    neighbours matter. Iterates x <- (A + I) x like networkx (the + I stops two-sided graphs from flip-flopping).
    Scaled to add up to 1."""
    idx = {u: i for i, u in enumerate(nodes)}
    n = len(nodes)
    A = np.zeros((n, n))
    for a, b, w in edges:
        A[idx[a], idx[b]] += w
        A[idx[b], idx[a]] += w
    x = np.full(n, 1.0 / n)
    for _ in range(max_iter):
        new = A @ x + x
        new = new / new.sum()
        if np.abs(new - x).sum() < tol:
            return {u: float(new[i]) for u, i in idx.items()}
        x = new
    return {u: float(x[i]) for u, i in idx.items()}


def per_component(score_fn, nodes: list, edges: list):
    """HITS and eigenvector only work inside one connected group (otherwise every group except the biggest scores 0).
    Score each group on its own, then multiply by the group's share of all link weight, so scores stay comparable
    across groups and still add up to 1 overall."""
    total = sum(w for _, _, w in edges)
    outs = None
    for comp in components(nodes, edges):
        cs = set(comp)
        ce = [e for e in edges if e[0] in cs]
        share = sum(w for _, _, w in ce) / total if total else 0.0
        res = score_fn(comp, ce)
        res = res if isinstance(res, tuple) else (res,)
        if outs is None:
            outs = [dict() for _ in res]
        for i, r in enumerate(res):
            for u, s in r.items():
                outs[i][u] = s * share
    if outs is None:
        return ({}, {}) if score_fn is hits else {}
    return tuple(outs) if len(outs) > 1 else outs[0]


def leiden_available() -> bool:
    try:
        import igraph  # noqa: F401
        import leidenalg  # noqa: F401
        return True
    except ImportError:
        return False


def communities(nodes: list, edges: list, method: str = "leiden", resolution: float = 1.0, seed: int = 42,
                return_method: bool = False):
    """Groups of nodes that mostly link among themselves. Undirected, weighted (pass A + A^T style edges: each
    unordered pair once with the summed weight). Numbered 1, 2, ... from the biggest group (ties: smallest id).
    Leiden needs python-igraph + leidenalg (pip extra `leiden`); without them Louvain (networkx) is used and the
    method actually used is returned when return_method=True, so outputs can record it."""
    nodes = sorted(nodes)
    idx = {u: i for i, u in enumerate(nodes)}
    used = method
    if method == "leiden" and not leiden_available():
        log.warning("leidenalg / python-igraph not installed: using Louvain (networkx) instead of Leiden")
        used = "louvain"
    if used == "leiden":
        import igraph as ig
        import leidenalg as la
        g = ig.Graph(n=len(nodes), edges=[(idx[a], idx[b]) for a, b, _ in edges])
        g.es["weight"] = [float(w) for _, _, w in edges]
        part = la.find_partition(g, la.RBConfigurationVertexPartition, weights="weight",
                                 resolution_parameter=resolution, seed=seed)
        groups = [[nodes[i] for i in p] for p in part]
    else:
        import networkx as nx
        G = nx.Graph()
        G.add_nodes_from(nodes)
        G.add_weighted_edges_from(edges)
        groups = [list(s) for s in nx.community.louvain_communities(G, weight="weight", resolution=resolution,
                                                                   seed=seed)]
    groups = sorted(groups, key=lambda s: (-len(s), min(s)))
    result = {u: i + 1 for i, s in enumerate(groups) for u in s}
    return (result, used) if return_method else result


def modularity(edges: list, comm: dict) -> float:
    """Q = sum over groups of (share of link weight inside the group) - (share expected by chance)^2.
    `edges`: undirected, each unordered pair once."""
    m = sum(w for _, _, w in edges)
    if m == 0:
        return 0.0
    inside, deg = {}, {}
    for a, b, w in edges:
        deg[a] = deg.get(a, 0) + w
        deg[b] = deg.get(b, 0) + w
        if comm[a] == comm[b]:
            inside[comm[a]] = inside.get(comm[a], 0) + w
    tot = {}
    for u, d in deg.items():
        tot[comm[u]] = tot.get(comm[u], 0) + d
    return float(sum(inside.get(c, 0) / m - (tot[c] / (2 * m)) ** 2 for c in tot))


def hhi(shares: Iterable[float]) -> float:
    """Herfindahl-Hirschman index: sum of squared shares (1 = everything in one place)."""
    return float(sum(s * s for s in shares))
