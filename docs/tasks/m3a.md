# M3a · HCO patient flow

> **Question:** how do patients move between hospitals and practices on the way to treatment, and which HCOs
> receive, keep or route them?
> **App:** [https://ankitgupta1729.github.io/madrigal-influence-demo/hco-flow/](https://ankitgupta1729.github.io/madrigal-influence-demo/hco-flow/) · **How it works:** [https://ankitgupta1729.github.io/madrigal-influence-demo/hco-flow/how-it-works/](https://ankitgupta1729.github.io/madrigal-influence-demo/hco-flow/how-it-works/)
> · **Notebooks:** `notebooks/m3a_hco_flow/` · **Code:** `src/renewal/m3a/` · **Settings:** `config/tasks/m3a.yaml`

## Why this task exists

Account teams work with institutions, not single doctors. M3a lifts the doctor-level journeys from M2a to the
HCO level, so Madrigal can see which institutions are entry points, which are treatment centres, and which hand
patients off. C3 uses the results to place devices.

## Steps

| Notebook | What | Why | How (short) |
|---|---|---|---|
| `m3a_01_hcp_hco_mapping` | Primary HCO, category and flags per doctor; exception list; reconciliation | Each claim must land on one HCO, and shared doctors must be visible | Spark usable claims → counts → [BR-05](../business-rules/BR-05-primary-hco.md) (vectorised); reference-match rate with a Wilson interval |
| `m3a_02_handoffs` | Each consecutive stage pair: handoff (another HCO within the window), stay, unknown, or dropped (too late) | Handoffs are the edges of the HCO graph | Spark `LEAD` over each patient's stages; window sensitivity at 90 / 180 / 365 days |
| `m3a_03_hco_graph` | Flow matrix; strength, retention, HHI, PageRank, betweenness, communities; permutation test; rank stability; system roll-up | Finds receivers, routers and referral ecosystems | [Graph algorithms](../methods/graph-algorithms.md); [modularity test](../methods/statistics.md#modularity-permutation-test); [Poisson bootstrap](../methods/statistics.md#poisson-bootstrap) |
| `m3a_04_handover_c3` | One row per HCO for C3 + personalised PageRank from every HCO | C3's reach factor | [Personalised PageRank](../methods/graph-algorithms.md#personalised-pagerank) |

## Results on the synthetic data

| | |
|---|---|
| Doctors mapped | 100: 67 single, 32 multi (shared), 1 unaffiliated |
| Reference-parent match | 87 / 93 = 93.5% (target 80%) |
| Stage steps | 2,577: 1,566 stays, 1,011 handoffs |
| Communities | 3 (Leiden), modularity 0.665 vs shuffled −0.03 ± 0.06, p = 0.002 |

## Guardrails

Only counts leave M3a-02 ([GR-03](../business-rules/GR-03-aggregate-only-outputs.md)). Small flows are suppressed in
`n_display` ([GR-01](../business-rules/GR-01-small-cell-suppression.md)). No market-share or access-status claims.
