# Graph algorithms

Doctors (phase 1, C4) and HCOs (M3a) form weighted networks. Every score is written out as a small, explicit function
in `src/renewal/graph.py` (and `src/renewal/c4/core.py`), so a reviewer can check the maths by hand. Unit tests compare
each function with networkx (`tests/unit/test_graph.py`).

**Why explicit functions instead of only calling networkx?** Three reasons. (1) The same code runs on Fabric, where
the default runtime has networkx but not igraph. (2) Each step can be explained and checked on a 5-node example.
(3) Tie-breaking and dangling-node handling are pinned down, so results are reproducible.

The networks are small after aggregation (hundreds to tens of thousands of nodes), so the graph maths runs on the
Spark driver. Spark does the heavy part: turning millions of claims into one row per pair.

---

## Degree and strength

Degree = number of links of a node. Strength = sum of its link weights (patients). In a directed graph, *in* means
arriving and *out* means leaving. **Why both:** a GI doctor linked to 2 endos with 40 patients is different from one
linked to 20 endos with 1 patient each. Strength measures volume, degree measures reach.

## PageRank

A random walker follows a link out of the current node with probability *d* = 0.85 (chosen in proportion to the link
weights), and otherwise jumps to a random node:

```
PR(v) = (1 − d)/N + d · [ Σ over u→v of PR(u) · w(u,v) / out_strength(u)  +  Σ over dangling u of PR(u)/N ]
```

It is iterated until the total change is < 1e-12. Scores add up to 1.

**Why.** A node is important if important nodes send it patients. That is exactly "influence" in a referral network. The
damping factor 0.85 is the standard value and keeps the walk from getting stuck. Dangling nodes (no outgoing links)
hand their score to everyone, so no score leaks. **Self-loops are removed** in M3a (patients staying at the same
HCO): otherwise an HCO that keeps its patients would rank itself up. Retention is reported separately.

**Example.** On the 3-node chain A→B→C (weights 1), PageRank ranks C > B > A: C collects everything that flows down
the chain.

**Used in:** phase-1 doctor influence, M3a HCO scores, C4 hub ranking. `graph.pagerank`.

## Personalised PageRank

The same walk, but the jump always returns to one chosen start node *s*. PPR(s → v) is "how much of s's patient flow
ends up at v, directly or through others". M3a-04 computes it from every HCO. C3 uses **reach outside self** =
1 − PPR(s → s).

**Why.** Direct flows only show one step. PPR counts the downstream network a device placed at *s* would feed.

## Eigenvector centrality

The leading eigenvector of the adjacency matrix: a node scores high when its neighbours score high. It is computed
with power iteration on (A + I), and the identity keeps the iteration from oscillating on bipartite graphs, such as
endo ↔ GI networks.

**Per component.** In a graph with several disconnected groups, plain eigenvector centrality gives zero to every group
except the largest. `graph.per_component` scores each connected group on its own, then multiplies by the group's
share of the total link weight. Scores stay comparable and still add up to 1.

## HITS (hubs and authorities)

Two scores per node: a good **hub** points to good authorities, and a good **authority** is pointed to by good hubs
(h = A·a, a = Aᵀ·h, normalised, iterated). In C4 the endos are hubs (senders) and the GI/Hep doctors are authorities
(receivers).

**Why for C4.** The endo → GI/Hep network is bipartite and directed. HITS is designed for exactly this two-role
structure, while PageRank mixes the roles.

## Betweenness

Share of shortest paths between other pairs of nodes that pass through a node (M3a). Distance = 1 / weight, so a
heavy flow is a *short* path. **Why:** finds the HCOs that act as routers between parts of the network, which is
different from receiving many patients. Computed with networkx (Brandes' algorithm).

## Communities (Leiden / Louvain)

Groups of nodes that link more among themselves than chance would predict. The algorithm maximises **modularity**:

```
Q = Σ over groups c of [ (weight inside c) / m  −  ( (total degree of c) / 2m )² ]
```

* **Leiden** (Traag et al. 2019, `leidenalg`) is used when it is installed. It guarantees well-connected communities.
  **Louvain** (networkx) is the fallback, and the method actually used is recorded in a `community_method` column.
* Directed flows are made undirected as A + Aᵀ.
* Seed 42 and resolution 1.0 come from config. Groups are numbered 1, 2, … from the largest.

**Why.** C3 caps picks per community, so devices are spread across referral ecosystems. C4 uses "same community" as
a link-prediction feature. Leiden fixes a known Louvain flaw (badly connected communities). Louvain is kept as a
fallback because the Fabric runtime may not ship igraph.

**Is it real?** See the [modularity permutation test](statistics.md#modularity-permutation-test).

## HHI

Herfindahl-Hirschman index: the sum of squared shares. 1 means everything goes to one place, 1/n means spread evenly.
It is used for a doctor's claims across HCOs (BR-05 context) and an HCO's outflow across destinations (M3a).
**Why:** a single, well-known concentration number that does not depend on choosing a threshold.

## Disparity filter (backbone)

Serrano, Boguñá & Vespignani (2009). For a doctor with *k* links and a link carrying a share *p* of that doctor's
patients:

```
α = (1 − p)^(k − 1)
```

α is the chance that a link at least this strong appears if the doctor spread their patients over their *k* links
uniformly at random. A link is kept (backbone) when α < 0.05 at **either** end.

* A doctor with one link (k = 1) has p = 1 and no test is possible. That end is *undecided* and the other end decides.
  An isolated pair (k = 1 at both ends) is kept.
* `gold.c4_multiple_testing` reports tests × α (the expected false keeps if every link were noise).

**Example.** An endo with k = 5 GI links sends 12 of 20 patients to G1: p = 0.6 and α = 0.4⁴ = 0.0256 < 0.05, so the
link is kept. The same endo's 2-patient link has p = 0.1 and α = 0.9⁴ = 0.656, so it is dropped unless the GI end finds
it significant.

**Why not a fixed threshold ("keep links with ≥ 3 patients")?** A fixed cut removes every link of a small doctor and
keeps noise around big ones. The disparity filter judges each link against *that doctor's own* volume, so it is
scale-free and has one interpretable parameter.

## Link prediction (Adamic-Adar, Jaccard)

C4-03 suggests partners for endos with no or weak GI/Hep ties. N(x) is the set of x's neighbours in the
all-specialty shared-patient network.

| Feature | Formula | Intuition |
|---|---|---|
| common contacts | \|N(e) ∩ N(g)\| | colleagues in common |
| Jaccard | \|N(e) ∩ N(g)\| / \|N(e) ∪ N(g)\| | overlap relative to network size |
| Adamic-Adar | Σ over common z of 1 / ln(degree z) | a common contact who knows few people says more than a hub who knows everyone |
| same HCO | 0/1 | same primary hospital ([BR-05](../business-rules/BR-05-primary-hco.md)) |
| same community | 0/1 | same Leiden community |
| closeness | 1 − distance_km / 100 | partners are usually local |

**Score** = 0.35·AA′ + 0.15·Jaccard′ + 0.20·same HCO + 0.15·same community + 0.15·closeness. AA′ and Jaccard′ are
divided by their maximum within each endo, so all features are on [0, 1]. Candidates are filtered by distance (≤ 100
km), common contacts (≥ 1) and plan-rule coverage (≥ 50% of the endo's patients' plans allow that specialty), and
the top 3 per endo are kept.

**Example.** Endo E and GI G share contacts z₁ (degree 3) and z₂ (degree 20): AA = 1/ln 3 + 1/ln 20 = 0.910 + 0.334 =
1.244. z₁ contributes almost three times as much because a small practice in common is stronger evidence.

**Why these features.** Common-neighbour scores are the strongest simple predictors of new links in social and
collaboration networks (Liben-Nowell & Kleinberg 2007). Distance and same HCO add real-world constraints. The weights
are PROPOSED. The [backtest](statistics.md#auc-and-precisionk) measures them, and every suggestion is labelled
*inferred* ([GR-06](../business-rules/GR-06-observed-vs-inferred.md)).

**Implementation.** Vectorised with sparse matrices: for a block of (endo, GI) pairs, common = rowwise (A[e] ∘ A[g])
sums and AA = rowwise (A[e] ∘ A[g] ∘ 1/ln deg) sums. No Python loop over pairs, so it scales to production sizes.
