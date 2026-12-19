# BR-05 · Primary HCO by claim share (shared doctors flagged, not split)

| | |
|---|---|
| Status | **Proposed** (thresholds from the renewal deck; see the BR-05 thresholds guide) |
| Owner | Madrigal; implemented in M3a-01 |
| Used by | M3a-02/03/04 (HCO flow graph), C3 (doctor eigenvector per HCO, conversion per HCO), C4 (same-HCO feature, hub HCO) |
| Control file | `config/tasks/m3a.yaml` (`min_claims`, `single_top`, `multi_second`, `near_tie_gap`, `lookback_days`, `reference_match_target`) |
| Code | `src/renewal/m3a/br05.py` (`br05_one` = readable reference, `apply_br05` = vectorised; tests prove they agree), `src/renewal/m3a/pipeline.py` (`hcp_hco_mapping`) |

## What

Every doctor gets **one primary HCO** (hospital, clinic or practice), a **category** and up to three **flags**:

| Rule | Condition (on unrounded shares of usable claims in the last 365 days) | Result |
|---|---|---|
| 1 | fewer than `min_claims` (5) usable claims | the reference parent, `uncertain`. With no reference parent: `unaffiliated`, `missing` |
| 2 | top share ≥ `single_top` (60%) **and** second share < `multi_second` (25%) | `single` |
| 3 | second share ≥ `multi_second` (25%) | `multi`, `shared` |
| 4 | top − second < `near_tie_gap` (15 points) | `multi`, `shared` |
| 5 | anything else (no clear majority) | `single`, `uncertain` |
| 6 | exact tie for the top share | the reference parent if it is among the tied HCOs, else the lowest HCO id (H2 before H10) |
| final | claims-based primary ≠ reference parent | add `uncertain` |

A shared doctor keeps **one** primary HCO. Their flows are **not split** across HCOs. The flag tells every
downstream user to read their numbers with care.

## Why

* **Why claim share?** It is what the claims show: the place where the doctor actually bills MASH-relevant care. The
  reference "parent" in the doctor master data is often stale. It is kept as a fallback and a cross-check, not as the
  answer.
* **Why one primary, not a split?** Splitting a doctor 60/40 makes every flow fractional ("2.4 patients"), which
  cannot be suppressed or explained to the field. It also hides the real question: is this doctor shared?
  Flagging keeps the numbers whole and the uncertainty visible. The algorithms guide shows the split alternative for
  comparison.
* **Why these thresholds?** 60% means "most of the work is here". 25% for the second site means "a real second home,
  not noise". 15 points means "too close to call". The BR-05 thresholds guide walks through every boundary case.
  The values are PROPOSED: the M3a outputs (`category` counts, the exception list, the reference-match rate with its
  Wilson interval) show how many doctors each threshold moves.
* **Why at least 5 claims?** With 2 claims, one claim is 50%. Shares from tiny counts swing wildly, so the reference
  parent is the safer guess, flagged `uncertain`.
* **Why the lowest id on exact ties?** Any fixed rule works. A fixed rule makes the result reproducible. "Reference
  parent if tied" comes first because it uses real information. "H2 before H10" uses natural sort, so ids sort as
  people expect.
* **Why unrounded shares?** Rounding 59.96% to 60% would flip Rule 2. The rules always compare the exact ratios.

## How

1. Usable claims (Spark): valid NPI; not an organisation NPI in the doctor column; doctor in the reference table; inside
   the lookback. Claims with a facility not in the HCO list are counted and dropped as "unknown". Every step is
   counted in `gold.m3a_mapping_reconciliation`.
2. Claims per (doctor, HCO), then shares per doctor.
3. Rules 1–6 and the final check, vectorised over all doctors (`apply_br05`).

**Worked examples** (thresholds 5 / 60% / 25% / 15 points):

| Doctor | Claims by HCO | Shares | Result |
|---|---|---|---|
| Rao | H1: 9, H2: 1 | 90% / 10% | Rule 2 → single, H1 |
| Khan | H2: 6, H3: 4 | 60% / 40% | Rule 3 → multi, shared, H2 |
| Lee | H4: 5, H5: 4, H6: 3 | 42% / 33% / 25% | Rule 3 → multi, shared, H4 |
| Diaz | H7: 11, H8: 4, H9: 4, H10: 1 | 55% / 20% / 20% / 5% | Rule 5 → single, uncertain, H7 |
| Kim | H2: 3, H10: 3 | 50% / 50% | Rule 3 + Rule 6 (tie): H2, or the reference parent if it is H10 |
| Ng | H3: 3 | 3 claims | Rule 1 → reference parent, uncertain |

## Checks (M3a-01)

1. Valid doctors in = rows out. 2. single + multi + unaffiliated = rows. 3. Claims in = used + excluded.
4. Each doctor's shares add up to 100%. 5. Reference-match rate vs `reference_match_target` (80%), with a Wilson
interval, reported in `gold.m3a_stat_tests`. Unit tests check that `apply_br05` equals `br05_one` on thousands of
random doctors, and they cover every rule boundary (59.99% vs 60%, 24.99% vs 25%, gap 14.99 vs 15).

## Change it

Edit the thresholds in `config/tasks/m3a.yaml`. The config validation checks that 0 < multi_second < single_top ≤ 1 and
min_claims ≥ 1. Then compare `gold.m3a_hcp_hco_map` (`category`, `reason`) before and after.
