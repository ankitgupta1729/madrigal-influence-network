# M2a · HCP pathway funnel

> **Question:** where do patients stall between their first liver test and Rezdiffra, and does that differ by how
> central the doctor is in the referral network?
> **App:** [https://ankitgupta1729.github.io/madrigal-influence-demo/funnel/](https://ankitgupta1729.github.io/madrigal-influence-demo/funnel/) · **How it works:** [https://ankitgupta1729.github.io/madrigal-influence-demo/funnel/how-it-works/](https://ankitgupta1729.github.io/madrigal-influence-demo/funnel/how-it-works/)
> · **Notebooks:** `notebooks/m2a_funnel/` · **Code:** `src/renewal/m2a/pipeline.py` · **Settings:** `config/tasks/m2a.yaml`

## Why this task exists

Madrigal sees Rezdiffra starts, but not where the patients who never started were lost. A funnel by stage, doctor and
month shows the drop-offs. Conversion and time-to-next-stage show how big and how slow they are. The maturity
curves show how a doctor's patients progress as the doctor gains experience with testing. M2a is an **internal proof
of concept**: no doctor performance labels ([GR-02](../business-rules/GR-02-association-not-causation.md)).

## Steps

| Notebook | What | Why | How (short) |
|---|---|---|---|
| `m2a_01_definitions` | Definition pack: every stage code, exclusions, the rule text, the version | Sign-off record required by SOW 3 | Reads the reference CSVs ([BR-01](../business-rules/BR-01-patient-stages.md), [BR-02](../business-rules/BR-02-therapy-definition.md)) |
| `m2a_02_episodes_funnel` | One episode per patient (first date and doctor per stage), the doctor × month funnel, the stage table for M3a | Counting patients once per stage keeps every rate honest | Spark: tag, exclude, window `row_number` (date, specialty rank, NPI), pivot; suppression ([GR-01](../business-rules/GR-01-small-cell-suppression.md)) |
| `m2a_03_conversion_survival` | Conversion T→D, D→Tx, Tx→R, T→R within 90 / 180 days; Kaplan-Meier time to next stage | Shows how many patients move on and how fast | Observed denominators + [Wilson](../methods/statistics.md#wilson-interval); [Kaplan-Meier](../methods/statistics.md#kaplan-meier) from daily counts |
| `m2a_04_maturity_stats` | Cohort curves by PageRank group, bootstrap bands, log-rank and chi-square / Fisher | Do patients of more central doctors progress differently? (association only) | Month 0 = doctor's first test; right-censoring; [bootstrap](../methods/statistics.md#bootstrap), [log-rank](../methods/statistics.md#log-rank-test), [2×2](../methods/statistics.md#chi-square-and-fisher-exact-test) |

## Inputs and outputs

* Reads `silver.claims`, `silver.hcps`, `silver.patients`, `gold.phase1_influence`.
* Writes `gold.m2a_definition_pack`, `gold.m2a_funnel_hcp_month`, `gold.m2a_conversion`, `gold.m2a_km`,
  `gold.m2a_maturity`, `gold.m2a_maturity_bands`, `gold.m2a_maturity_doctors`, `gold.m2a_stat_tests`,
  `gold.m2a_reconciliation`, and the internal `silver.m2a_episodes` and `silver.m2a_stage_table` (patient-level, used by
  M3a, C2, C3, C4). Column-level detail: [data dictionary](../data-dictionary.md).

## Results on the synthetic data

| | |
|---|---|
| Claims read → kept | 9,507 → 9,503 (2 invalid NPI, 1 unknown doctor, 1 after the data end) |
| Patients with an episode | 2,464 (68 excluded by code, 8 under 18) |
| Reached tested / diagnosed / treated / Rezdiffra | 2,314 / 1,589 / 807 / 331 |
| T→R within 180 days (observed patients) | 14.1% (95% CI 12.5–15.9%) of 1,646 |
| Tx→R within 180 days | 38.4% (34.1–43.0%) of 450 |
| Log-rank, most central group vs the rest | p = 0.61 (no evidence of a difference) |

Note `naive_rate_all_patients` in `gold.m2a_conversion`: dividing by *all* patients instead of the observed ones
gives 12.7% instead of 14.1% for T→R. That is the bias that observed denominators remove.

## Change it

Code lists: `config/reference/stage_codes.csv`, `exclusion_codes.csv` (raise `code_list_version`). Windows,
groups, bootstrap runs: `config/tasks/m2a.yaml`. Re-run `m2a_*` and everything downstream.
