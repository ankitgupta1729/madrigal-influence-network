# GR-01 · Small-cell suppression

| | |
|---|---|
| Setting | `run.min_cell_size: 11` in `config/pipeline.yaml` (PROPOSED) |
| Code | `renewal.utils.suppress`, `renewal.m2a.pipeline.suppress_col` (Spark), `*_display` columns |
| Checked by | C4-04 ("small cells suppressed in …"), unit tests |

## What

Any count from 1 to `min_cell_size − 1` (1–10) shown outside the analytics team is replaced by the text `<11`.
0 stays 0. The raw count stays in its own column for internal QA. Display columns end in `_display`:
`shared_display`, `in_strength_display`, `relevant_patients_display`, `tested_display`, `device_tests_display`, …

## Why

* A small count can identify a person. "2 patients of Dr X started Rezdiffra in May" can point to two real people
  when combined with other knowledge. Industry practice (CMS cell-size policy, many data-use agreements) suppresses
  cells below 11.
* **Why keep 0?** "Nobody" reveals no individual, and hiding zeros would make every sparse table unreadable.
* **Why a separate display column instead of overwriting?** Checks and statistics need the true numbers. The app
  and exports show `_display`. Both stay in one row, so they cannot drift apart.
* **Why configurable?** Data-use agreements differ (some use 11, some 20). Change it in one place.

## How

`suppress(n, k)` returns `"<k"` if `0 < n < k`, else `str(n)`. Spark uses the same rule as a column expression. Rates
built on small denominators are not suppressed on their own: they carry intervals (Wilson / Poisson) that are
honest about the uncertainty. Their counts are suppressed.

**Example** (k = 11): 0 → `0`, 3 → `<11`, 10 → `<11`, 11 → `11`, 250 → `250`.

## Change it

`run.min_cell_size` in `config/pipeline.yaml`, or per environment.
