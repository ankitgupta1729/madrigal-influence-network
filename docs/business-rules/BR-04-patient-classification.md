# BR-04 · Which patients count (patient classification)

| | |
|---|---|
| Status | **Proposed** (waits on DA-02: access to Madrigal's patient-segment model; fallback DA-04) |
| Owner | Madrigal |
| Used by | M2a (the funnel population) and everything built on M2a episodes: M3a-02, C2-02, C3 conversion, C4 "MASH-relevant" visits |
| Control files | `config/reference/stage_codes.csv`, `config/reference/exclusion_codes.csv`, `config/tasks/m2a.yaml` (`min_age`) |
| Code | `src/renewal/m2a/pipeline.py` (`episodes`), `src/renewal/c4/pipeline.py` (`relevant_visits`) |

## What

A patient is **in scope** (MASH-relevant) when they have at least one stage claim under [BR-01](BR-01-patient-stages.md)
(a liver-fibrosis test, a MASH diagnosis, a therapy or Rezdiffra), have no exclusion code, and are an adult.
That is the **rule-based fallback** (DA-04). When Madrigal's predictive patient segments become available (DA-02), the
segment table becomes an extra filter: only patients in the agreed segments count.

C4 uses the same definition: a visit is MASH-relevant when its patient has an M2a episode.

## Why

* **One population for every task.** If M2a, C2 and C4 each defined "MASH patient" their own way, their numbers would
  not reconcile and a reviewer could not compare them. Building the population once (M2a-02) and reading it everywhere
  makes every count traceable to one definition and one `code_list_version`.
* **Why rules first?** The segment model is not available yet (DA-02). A rule-based population lets every task run
  now, and the rules are explainable line by line.
* **Why exclude rather than down-weight?** A probability-weighted population would make every count fractional and
  much harder to explain or suppress ([GR-01](GR-01-small-cell-suppression.md)). Exclusion is simple, conservative and
  auditable.
* **Known limitation.** Rules catch patients once they generate a claim in the code lists. Undiagnosed patients with
  no test are invisible. That is the gap the model segments are meant to fill.

## How

1. M2a-02 builds `silver.m2a_episodes` (internal, patient-level), following BR-01.
2. Downstream tasks join on `patient_id` to that table and never rebuild the population. C4-02 reads it in
   `relevant_visits()` and drops non-relevant visits with a counted reason ("not MASH-relevant").
3. With segments (future): add a `segments` source in the environment file and a filter in `episodes()` on the agreed
   segment values. That is a planned, documented extension point, not a silent change.

## Checks

* M2a: no excluded or under-age patient remains; one episode per patient.
* C4: visits read = kept + dropped, with "not MASH-relevant" as its own counted line.

## Change it

Edit the code lists or `min_age` and raise `code_list_version`. A switch to model segments is a new rule version
(`BR04_v2`) agreed at OPS-04.
