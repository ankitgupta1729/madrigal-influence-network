# Entity resolution: matching device sites to HCOs (C2-01)

The Velacur device feed names its site in free text ("Lakeside G.I. Assoc., 12 Main St."). Claims use HCO ids. C2
must link the two before it can compare device tests with claims. Code: `src/renewal/c2/pipeline.py`
(`normalise`, `resolve_sites`) and `src/renewal/stats.py` (`token_set_ratio`). Settings: `config/tasks/c2.yaml` →
`site_match`. Abbreviations: `config/reference/abbreviations.csv`.

## Normalisation

1. Lower-case everything.
2. Join split initials: `g.i.` → `gi`.
3. Replace punctuation with spaces.
4. Expand abbreviations word by word (`ctr` → `center`, `st` → `street`, `assoc` → `associates`, …).

**Why.** Most mismatches are formatting, not real differences. Normalising first makes the fuzzy score measure content.

## Token set ratio

`token_set_ratio(a, b)` (the rapidfuzz / fuzzywuzzy definition, re-implemented in pure Python, so it needs no package
on Fabric; tests show it equals rapidfuzz on 5,000 random pairs):

1. Split both strings into word sets. Let I = the sorted shared words, and A′, B′ = the sorted words that only one
   side has.
2. Compare three strings: `I`, `I + A′`, `I + B′`. Take the best pairwise **indel similarity**
   (100 × (1 − insertions and deletions needed / total length)).

**Why this score.** It ignores word order ("Center Lakeside" = "Lakeside Center"), and a name that is a subset of the
other ("Lakeside GI" vs "Lakeside GI Associates") scores 100. Device operators type short names, so subsets are common.

**Example.** `lakeside gi associates` vs `lakeside gi`: I = "gi lakeside", A′ = "associates", B′ = "".
Comparing I with I + B′ gives 100.

## Decision rule

For each site the best HCO is chosen by the combined score:

```
combined = address_weight · address score + (1 − address_weight) · name score      (address_weight = 0.6)
```

| Condition | Result |
|---|---|
| normalised address identical **and** name score ≥ 50 | match ("exact address + similar name") |
| combined ≥ `threshold` (90) | match ("fuzzy") |
| threshold − `review_band` (75) ≤ combined < 90 | review list ("borderline") |
| below 75 | review list ("no match") |

**Why the address weighs more.** Names vary a lot (brand names, departments). A street address is more stable. An
exact address alone is not enough, though: two practices can share one building, so the name must also be
reasonably similar.

**Why a review list instead of a lower threshold.** A wrong match silently moves tests to the wrong hospital and
corrupts the capture rate and C3 demand. A short manual review list costs minutes and catches it.

Output: `gold.c2_site_resolution` with the normalised text, best candidate, the three scores, the method and the
accepted `hco_id` ("" if under review).
