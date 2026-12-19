# Placement engine: scoring and selection (C3)

Code: `src/renewal/c3/core.py` (pure functions, unit-tested) and `src/renewal/c3/pipeline.py`. Settings:
`config/tasks/c3.yaml` (all PROPOSED).

## Z-scores and the composite

Five factors per eligible site: demand, reach, conversion, overlap, access ([C3 task doc](../tasks/c3.md)). They
have different units (tests, scores, shares), so each is standardised across the eligible sites:

```
z = (value − mean) / standard deviation        (population sd; 0 if every site has the same value)
composite = Σ weight_f · z_f        weights: demand 0.30, reach 0.25, conversion 0.20, overlap −0.15, access 0.10
```

The absolute weights add up to 1 (checked at config load). Overlap has a negative weight, so a site whose catchment
overlaps an existing device is pushed down.

**Example.** Demand values 10, 20, 30: mean 20, sd 8.165, z = −1.22, 0, +1.22.

**Why z-scores.** Without them the factor with the largest numbers (demand counts) would dominate whatever the
weights. Z-scores make "0.30 for demand" mean what it says. **Why a linear composite.** Each site's rank can be
explained factor by factor (`c_<factor>` columns = weight × z). The weight-sensitivity table shows how fragile the
ranking is.

## Greedy maximum coverage

Choosing *k* sites to cover the most demand is the *maximum coverage* problem, which is NP-hard. The greedy algorithm
picks, round by round, the site that adds the most **not-yet-covered** demand. It always gets at least
1 − 1/e ≈ 63% of the best possible coverage, and in practice usually the best answer or close to it.

The engine combines this with the composite:

1. Each round, recompute the demand factor as **uncovered** demand (areas already served by this cycle's picks count
   0), using the same mean and sd as the base z-score. Keep the other factors' contributions fixed.
2. Skip sites whose community already has `max_per_community` (2) picks: this spreads devices across referral
   ecosystems.
3. Skip sites that would add less than `min_new_demand` (1): a site that serves no one new is never picked, but it can
   still be on the bench.
4. Pick the highest score. Ties go to the higher uncovered demand, then the lowest HCO id.
5. After `n_pick` rounds (or when no site qualifies), the **bench** is the best remaining sites.

**Example.** S1 covers areas {A, B, C}, S2 covers {B, C}, S3 covers {D}, with demand A = 5, B = 10, C = 10, D = 8.
Round 1 picks S1 (25). Round 2: S2 now adds 0 (B and C are covered) and S3 adds 8, so S3 is picked, even though S2
had more demand on its own.

**Why greedy instead of an exact solver.** It is transparent (each round is one table row in `gold.c3_picks`),
fast, and easy to combine with the community cap. The **swap check** tests every single (pick, bench) swap and reports
any that would cover more demand (`gold.c3_swap_check`). It is reported, not applied: a person decides
([GR-07](../business-rules/GR-07-human-approval-and-field-gate.md)). `core.best_coverage` (exhaustive search) is used
in the tests to confirm greedy on small cases.

## Stability and sensitivity

* **Pick stability:** redraw each area's demand from Poisson(observed), re-run the whole selection 300 times, and
  report each site's pick probability (`gold.c3_pick_stability`). A pick at 95% is robust; one at 40% is a coin flip
  that should be discussed.
* **Weight sensitivity:** move one weight by ±0.10 (away from zero), rescale so the absolute weights add up to 1, and
  re-run. The table reports the new picks, how many are the same as before, and the Spearman correlation of the full
  ranking (`gold.c3_weight_sensitivity`).
