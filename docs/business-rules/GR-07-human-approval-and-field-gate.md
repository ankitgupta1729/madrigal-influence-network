# GR-07 · Human approval and the field-use gate

| | |
|---|---|
| Applies to | C3 (each placement cycle), C4 (evidence pack), any field use |
| Outputs | `gold.c3_decision_log` (template), C4-04 run summary with limitations |

## What

* The engine **proposes**; people **decide**. Each C3 cycle writes a decision-log row per pick with
  `decision = pending`, an empty `reason`, `decided_by` and `decided_at`. The business fills these in (approve,
  override, defer).
* Nothing goes to the field before Madrigal's review and Legal / Privacy / Compliance sign-off (OPS-06), and not
  before the field-use gate (OPS-07). M2a and M3a are internal proofs of concept and never go to the field.

## Why

* Placement depends on things the data does not hold: site relationships, contracts, staffing. A person must be
  accountable for each decision, and the log records why a pick was overridden.
* The bench, swap check, pick stability and weight sensitivity exist so the reviewer can see how robust each pick
  is before approving it.
* Legal review is a contractual condition (SOW 3) because the outputs name real doctors and institutions in production.

## How

C3-03 writes the template. The C4 evidence pack lists its limitations in the run summary. The app marks synthetic
data and "inferred" labels clearly.
