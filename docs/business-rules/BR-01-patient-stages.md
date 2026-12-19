# BR-01 · Patient stage definitions

| | |
|---|---|
| Status | **Proposed** (code list version `BR01_v1`) |
| Owner | Madrigal (sign-off at OPS-04); drafted in M2a-01 |
| Used by | M2a-01…04 (funnel), M3a-02 (handoffs), C2-02 (starts after testing), C3 (conversion factor), C4 (which patients are MASH-relevant) |
| Control files | `config/reference/stage_codes.csv`, `config/reference/exclusion_codes.csv`, `config/reference/specialties.csv` (`same_day_rank`), `config/tasks/m2a.yaml` |
| Code | `src/renewal/m2a/pipeline.py` → `definitions()`, `clean_claims()`, `episodes()` |

## What

A patient's journey is split into four **stages**, always in this order:

| Stage | Name | Means | Example codes (synthetic) |
|---|---|---|---|
| `T` | tested | first liver-fibrosis test | PX 91200 (elastography, includes Velacur), PX 76981, LAB FIB4 |
| `D` | diagnosed | first MASH / NASH diagnosis | DX K75.81 |
| `Tx` | treated | first therapy claim, see [BR-02](BR-02-therapy-definition.md) | RX WEGOVY, RX OZEMPIC, RX REZDIFFRA |
| `R` | Rezdiffra | first Rezdiffra dispense | RX REZDIFFRA, SP REZDIFFRA |

For each patient and stage the pipeline keeps the **first** qualifying claim: its date and its doctor. That gives one
**episode** row per patient (`silver.m2a_episodes`) and one **stage row** per patient and stage
(`silver.m2a_stage_table`).

Three more rules apply:

1. **Exclusions.** A patient with any exclusion code is removed from every stage. The synthetic list has alcohol-related
   liver disease (K70.30) and chronic hepatitis C (B18.2).
2. **Minimum age.** A patient younger than `min_age` (18) at their first stage event is removed.
3. **Same-day ties.** When two doctors bill the same stage on the same first day, the doctor whose specialty has the
   lowest `same_day_rank` wins (primary care 1, GI 2, hepatology 3, endocrinology 4, …). If the specialties are
   equal, the lowest NPI wins.

## Why

* **Why stages at all?** The business question is "where do patients stall between testing and Rezdiffra?". Fixed
  stages turn millions of claims into a funnel that can be counted by doctor and month and compared over time.
* **Why first occurrence?** A patient tested five times is still one tested patient. Counting every claim would
  inflate busy practices and make conversion rates meaningless, because the numerator and the denominator would
  count different things. The first date also gives a clean "time to next stage" for Kaplan-Meier.
* **Why code lists in a CSV?** The lists will change (new codes, a payer's own codes, Madrigal's decisions). A CSV
  can be reviewed by non-programmers, diffed in Git, and signed off as is, and the code never changes.
* **Why exclusions?** Alcohol-related and viral liver disease are different conditions with different treatments.
  Leaving those patients in would make the MASH funnel look leakier than it is. Excluding the *patient* (not only
  the claim) is the conservative choice: their later MASH-looking claims are unreliable too.
* **Why a minimum age?** Rezdiffra is approved for adults. Children's claims would sit in the funnel with no way to
  convert.
* **Why the same-day rank?** On a busy day a GP and a hepatologist may both bill a test for the same patient. The
  funnel needs one doctor per stage. The rank gives the stage to the doctor most likely to have *initiated* it (the
  referring GP for a test, the specialist for a diagnosis). The NPI tie-break makes the result reproducible: the same
  input always gives the same output, on any machine.
* **Rejected alternatives.** *"Last occurrence"* hides how early patients enter. *"Count all claims"* is explained
  above. *"Require stages in order"* (drop a patient diagnosed before being tested) would silently lose real
  patients whose test was outside the data. Instead, stages keep their own first dates, and conversion uses observed
  denominators (see [statistics](../methods/statistics.md#wilson-interval)).

## How

1. `clean_claims()`: keep claims with a valid NPI ([GR-05](GR-05-data-controls-and-reconciliation.md)) from a known
   individual doctor, dated on or before `run.data_end`. Every dropped row is counted in `gold.m2a_reconciliation`.
2. Tag each claim with every stage whose code list contains its `(code_type, code)`. One Rezdiffra claim is both
   `Tx` and `R` on purpose: Rezdiffra is a therapy.
3. Remove patients with an exclusion code (`left_anti` join).
4. For each `(patient, stage)` pick row 1 of the window ordered by `event_date, same_day_rank, hcp_npi`.
5. Remove patients younger than `min_age` at their earliest stage date (`year(first date) − birth_year`).
6. Pivot to one row per patient: `T_date, T_npi, D_date, …, furthest_stage`.

**Worked example.**

| claim | patient | doctor (specialty) | date | code | stage(s) |
|---|---|---|---|---|---|
| 1 | P1 | Dr A (PCP) | 2026-01-10 | LAB FIB4 | T |
| 2 | P1 | Dr B (HEP) | 2026-01-10 | PX 91200 | T |
| 3 | P1 | Dr B (HEP) | 2026-02-02 | DX K75.81 | D |
| 4 | P1 | Dr B (HEP) | 2026-03-15 | RX REZDIFFRA | Tx, R |
| 5 | P2 | Dr C (GI) | 2026-01-05 | DX K70.30 | exclusion |

P1: two tests on 10 Jan. Dr A (rank 1) beats Dr B (rank 3), so `T = 10 Jan, Dr A`, `D = 2 Feb, Dr B`,
`Tx = R = 15 Mar, Dr B`. P2 is excluded entirely.

## Where

* Definition pack for sign-off: `gold.m2a_definition_pack` (one row per code, with the rule text and the version).
* Every output table carries `code_list_version` (from `config/tasks/m2a.yaml`), see [GR-05](GR-05-data-controls-and-reconciliation.md).

## Checks

* Every stage in `stage_order` has at least one code. No code is both a stage code and an exclusion.
* Claims read = kept + dropped. Exactly one episode row per patient, and one stage row per patient and stage.
* Funnel totals = episodes reaching each stage. No excluded or under-age patient remains.
* Unit tests (`tests/unit/test_m2a_rules.py`) run the worked example above.

## Change it

* Add or remove a code: edit `stage_codes.csv` / `exclusion_codes.csv` and raise `code_list_version`.
* Change the order of the funnel or add a stage: edit `stage_order` and `stage_names` in `config/tasks/m2a.yaml` and
  add the codes. The config validation stops the run if a stage has no codes.
* Change who wins same-day ties: edit `same_day_rank` in `specialties.csv` (`others_same_day_rank` covers specialties
  not listed).

**Open questions for Madrigal:** the final code lists (with NDCs for therapies). Should a diagnosis without a test
start an episode? Today it does, with `T` empty. Should exclusion look back over the whole history, or only before
the first MASH claim?
