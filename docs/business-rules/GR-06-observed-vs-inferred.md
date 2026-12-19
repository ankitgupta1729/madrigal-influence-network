# GR-06 · Observed vs inferred; a shared hospital is not a partnership

| | |
|---|---|
| Applies to | C4 (partner hubs, gaps, suggestions) |
| Code | `renewal.c4.pipeline` (`label`, `evidence_type`, `confidence`), C4-04 checks |

## What

* **Observed** links (`gold.c4_observed_links`, `label = observed`) are pairs of doctors who really shared patients,
  with the count, who saw the patient first, and the first and last dates as evidence.
* **Inferred** suggestions (`gold.c4_candidate_partners`, `label = inferred`) are pairs with **no** shared patient yet,
  scored by link prediction. They are stored in a different table, never mixed with observed links, and never repeat
  an observed pair.
* Working at the same hospital is only one weighted feature (`same_hco`, weight 0.20). It is never enough on its own:
  a suggestion needs at least `min_common_contacts` shared contacts in the network.
* Every row has a `confidence` (high / medium / low) built from explicit, documented conditions.

## Why

* SOW 3 forbids presenting a partnership without evidence. A field rep acting on an invented "relationship" is a
  compliance and credibility risk.
* Separate tables and labels make it impossible to blend the two in a report by accident. The C4-04 checks verify
  it across tables.
* Two doctors on the staff of a 900-bed hospital may never have met, so a shared HCO alone is weak evidence.

## How

C4-03 only scores pairs that are not linked. C4-04 re-reads the published tables and checks the labels, that no pair
appears in both, and that observed links have shared patients and evidence dates.
