# Statistical methods

Each method below follows the same layout: what it answers, the formula, a worked example, why it was chosen (and what
was rejected), its assumptions, and where it runs. All are implemented in `src/renewal/stats.py`. Unit tests compare
them with SciPy, lifelines and rapidfuzz on the same inputs (`tests/unit/test_stats.py`).

General reasoning that applies to all of them:

* **Report intervals, not just point estimates.** A 50% conversion rate from 2 patients and one from 2,000 are not the
  same finding. Every rate in the gold tables carries a 95% interval.
* **Observed denominators.** A rate "within 180 days" only uses patients (or months) whose full 180 days are inside the
  data (`run.data_end`). Otherwise recent patients would count as failures they have not had time to be.
* **Descriptive, not causal** ([GR-02](../business-rules/GR-02-association-not-causation.md)).

---

## Wilson interval

**Answers:** "what range of true rates is consistent with *x* successes out of *n*?" Used for conversion (M2a-03),
capture rate (C2-02) and the BR-05 reference-match rate (M3a-03).

With p̂ = x/n and z = 1.96:

```
centre = (p̂ + z²/2n) / (1 + z²/n)
half   = z · sqrt(p̂(1−p̂)/n + z²/4n²) / (1 + z²/n)
CI     = centre ± half
```

**Example.** 8 of 10 patients converted: p̂ = 0.80, Wilson 95% CI = **0.490 to 0.943**. The textbook "Wald" interval
0.80 ± 1.96·√(0.016) = 0.552 to 1.048 goes above 100%.

**Why Wilson.** Wald intervals fail exactly where this project lives: small n and rates near 0 or 1. Wilson never leaves
[0, 1] and keeps close to 95% coverage even for n = 10. Clopper-Pearson (exact) is valid but too wide. Wilson is the
usual recommendation (Brown, Cai & DasGupta 2001).

**Code:** `stats.wilson_ci(x, n)`.

## Exact Poisson interval

**Answers:** an interval for a *count* of events, used for "Rezdiffra starts per 100 tests" at a device site (C2-02).
Garwood's exact interval for k events:

```
lower = χ²(α/2; 2k) / 2        upper = χ²(1−α/2; 2k+2) / 2
```

Divide both by the number of tests and multiply by 100 to get "per 100 tests".

**Example.** 3 starts after 40 tests: k = 3 gives a 95% CI of 0.619 to 8.77 events, so **1.5 to 21.9 per 100 tests**
around the estimate 7.5.

**Why.** Starts after testing are counts in a period, not "x of n patients". Device data cannot be linked to patients
(no tokenization), so a binomial "share of tested patients" would be a false claim. An exact interval suits small k.

**Code:** `stats.poisson_ci(k)`.

## Kaplan-Meier

**Answers:** "how long until the next stage?" when some patients have not reached it *yet* (censored). Used for
T→D, D→Tx, Tx→R and T→R (M2a-03).

At each day t with nᵢ patients still at risk and dᵢ events:

```
S(t) = Π over event days tᵢ ≤ t of (1 − dᵢ / nᵢ)
```

A patient with no next stage by `data_end` is censored on that day: they count as at risk until then, never as a
failure.

**Example (handbook).** 10 patients, events on days 10, 20, 30, 50, 70 with censoring in between give
S = 0.9, 0.8, 0.686, 0.549, 0.366. The tests reproduce these numbers exactly.

**Why.** A plain "share converted" ignores time, and it penalises patients who have only just entered the data.
Kaplan-Meier uses every patient for as long as they are observed. The pipeline computes it from **aggregated counts**
per day (`kaplan_meier_counts`). Spark sends (day, events, censored) rows to the driver, never patient rows, so it
scales to any number of patients.

**Assumption:** censoring is unrelated to the outcome (patients leaving the data are not systematically about to
convert).

## Log-rank test

**Answers:** "do two groups move to Rezdiffra at different speeds?" (M2a-04: patients first tested by the most central PageRank group vs everyone else). At each
event time, compare each group's observed events with the events expected if both groups shared one curve:

```
O₁ − E₁ = Σ (d₁ᵢ − nᵢ₁ · dᵢ / nᵢ)
V       = Σ nᵢ₁ nᵢ₂ dᵢ (nᵢ − dᵢ) / (nᵢ² (nᵢ − 1))
χ²      = (O₁ − E₁)² / V,   1 degree of freedom
```

**Why.** It is the standard test for comparing survival curves, it uses censored patients properly, and it does not
assume any curve shape. It is computed from counts (`logrank_counts`) and matches lifelines to 10 decimals
(test: statistic 13.3792462147).

## Chi-square and Fisher exact test

**Answers:** "is the share different between two groups?" from a 2×2 table: Rezdiffra within 180 days by PageRank
group (M2a-04); starting to test by peer exposure (C2-03).

`two_by_two(a, b, c, d)` uses Pearson's chi-square when every expected count is ≥ 5, and Fisher's exact test
otherwise. The `test` column says which one ran.

**Why both.** Chi-square relies on a large-sample approximation that fails with small expected counts. Fisher's test is
exact, but it is conservative and slower for big tables. Choosing by the expected-count rule is the textbook practice.

**Example.** High exposure: 30 starts in 400 doctor-months. Low exposure: 12 in 380. All expected counts are well
above 5, so chi-square runs.

## Mann-Whitney U

**Answers:** "do testers sit in more central network positions than non-testers?" (C2-03, PageRank). U counts how
often a value from group X beats a value from group Y, with ties counting half. The output also reports
P(X > Y) = U / (n_x · n_y), a readable effect size ("a random tester is more central than a random non-tester 64% of
the time").

**Why.** PageRank values are heavily skewed (a few hubs). A t-test assumes roughly normal means. A rank test does not,
and it is robust to the outliers that hubs create.

## Bootstrap

**Answers:** "how uncertain is this curve?" for the M2a-04 maturity bands. Resample **doctors** with replacement
(`bootstrap_runs` = 2,000, seed 7), recompute the curve each time, and take the 2.5th and 97.5th percentiles at each
month.

**Why doctors, not patients.** The curve is per doctor cohort, so patients of one doctor are correlated. Resampling
the unit that was sampled (the doctor) keeps that correlation and gives honest bands.

## Poisson bootstrap

**Answers:** rank stability of HCO PageRank (M3a-03). It is also the model behind C3's pick stability.

Instead of resampling patients, give every patient an independent Poisson(1) weight in each replicate. A patient's
flows count w times. The weighted flow matrix comes from one matrix product (`np.bincount`), so 200 replicates
take seconds, and patient rows never leave Spark.

**Why.** It approximates the classic bootstrap (Hanley & MacGibbon 2006; used at scale by Google and Facebook) without
re-joining data per replicate. In C3 each area's demand is redrawn from Poisson(observed count), the whole greedy
selection is re-run 300 times, and the result is the share of runs in which each site is picked.

## Spearman rank correlation

**Answers:** "does the site ranking change if a weight changes?" (C3 weight sensitivity). Pearson correlation of the
ranks. 1 means the same order.

**Why ranks.** The decision is "which sites come first", so only the order matters, not the composite values.

## Modularity permutation test

**Answers:** "are the HCO communities real, or would any network this dense show the same modularity?" (M3a-03).

1. Compute Q on the real network (see [graph algorithms](graph-algorithms.md#communities-leiden--louvain)).
2. Shuffle the edges 500 times, keeping each HCO's total flow (degree-preserving), and recompute Q.
3. p = (1 + number of shuffles with Q ≥ real Q) / (1 + 500).

**Example (synthetic):** real Q = 0.665 vs shuffled −0.034 ± 0.064, so p ≈ 0.002.

**Why.** Modularity is always positive for some partition, even of random graphs. Without a null model, a Q of 0.3
means nothing.

## AUC and precision@k

**Answers:** "does the C4 suggestion score predict real future partnerships?" (C4-03 backtest).

* Pretend today is 180 days earlier, build the network from the past only, and score **every** unlinked endo × GI/Hep
  pair.
* A pair is "positive" if it started sharing patients in the next 180 days.
* **AUC** = probability that a random positive scores above a random negative (ties ½). 0.5 is a coin flip.
* **precision@3** = share of each endo's top-3 suggestions that came true, compared with the random rate.

**Why.** Link-prediction weights are PROPOSED. A time-split backtest is the honest way to know whether they mean
anything, and it compares the composite with each single feature (Adamic-Adar only, Jaccard only, distance only).

## Empirical Bayes shrinkage

**Answers:** a fair conversion rate for sites with few patients (C3 conversion factor).

```
shrunk rate = (x + k · p₀) / (n + k)      k = conversion_shrink_patients (20), p₀ = overall rate
```

**Example.** A site with 1 of 1 patients converted (100%) and p₀ = 30%: (1 + 20·0.3) / (1 + 20) = **33%**. A site with
60 of 100: (60 + 6) / 120 = **55%**.

**Why.** Without shrinkage the smallest sites would top the ranking by luck. This is the beta-binomial posterior mean
with a prior worth k patients. It is simple and explainable, and k is one config value.

## z-scores

See [optimisation](optimisation.md#z-scores-and-the-composite).
