# GR-02 · Associations, not causes; no doctor performance labels

| | |
|---|---|
| Applies to | M2a-04 (maturity curves, tests), C2-02/03 (testing → starts, peer exposure), M3a (flows), C4 (backbone, suggestions) |
| Where | `note` columns of every `*_stat_tests` table, docs, the app's wording |

## What

The outputs describe **what happened together**: "doctors with high peer exposure started testing more often".
They never say why: not "exposure *causes* testing", and never "Dr X is a poor converter". Doctor-level funnel
numbers are internal proof-of-concept material and never go to the field as performance labels.

## Why

* The data is observational claims. Busy specialists see sicker patients, early adopters differ from late ones, and
  nothing was randomised. Confounding is everywhere, so a causal claim would be wrong and could mislead field
  decisions.
* A significance test answers "could this difference be chance?". It does not answer "what caused it?". Each
  `stat_tests` row therefore says what was compared and adds "descriptive, not causal" where it matters.
* With many tests, some "significant" results are luck. C4 reports the number of disparity tests × α next to the links
  kept (`gold.c4_multiple_testing`), so readers see the expected false keeps.
* Labelling doctors by performance raises compliance issues (SOW 3, Legal review) and is not what the analysis can
  support.

## How

* Statistical outputs carry the test name, the question, the statistic, the p-value and a plain-language note.
* Conversion uses observed denominators and intervals; maturity curves are by PageRank group, never by named doctor.
* The docs (`docs/methods/statistics.md`) explain each test's assumptions and what it cannot tell you.
