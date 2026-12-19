# BR-02 · What counts as "started on therapy"

| | |
|---|---|
| Status | **Proposed** (part of code list `BR01_v1`) |
| Owner | Madrigal (OPS-04) |
| Used by | M2a stage `Tx` (and therefore conversion D→Tx, Tx→R, the funnel), C2-02 and C3 (via M2a episodes) |
| Control file | `config/reference/stage_codes.csv`, rows with `stage = Tx` |
| Code | `src/renewal/m2a/pipeline.py` → `episodes()` (stage tagging) |

## What

A patient is **treated** (`Tx`) on the first day they fill a prescription in the therapy list. In the synthetic list
that means a GLP-1 (Wegovy, Ozempic) or Rezdiffra. Rezdiffra is in both lists on purpose: it is a therapy (`Tx`) and
also the product (`R`). So a patient whose first therapy is Rezdiffra gets `Tx` and `R` on the same day.

## Why

* **Why a separate "treated" stage?** Many MASH patients first get a GLP-1 (for weight or diabetes) before, or instead
  of, Rezdiffra. Without a `Tx` stage, the gap between diagnosis and Rezdiffra mixes two different stories: "never
  treated" and "treated with something else". Madrigal needs to tell them apart.
* **Why does Rezdiffra count as therapy?** Otherwise a patient who goes straight to Rezdiffra would look untreated at
  the `Tx` stage. "Rezdiffra patients ⊆ treated patients" is a check, and it catches code-list mistakes early.
* **Why GLP-1s only, not every liver-related drug?** Vitamin E and pioglitazone are sometimes used off-label, but
  claims cannot say whether they were given for MASH. Including them would add noise. Madrigal can add them in
  the CSV after review. That is a code-list change, not a code change.
* **Rejected:** defining treatment as "any prescription after diagnosis" counts unrelated drugs, and it makes `Tx`
  depend on `D`, which breaks the per-stage first-occurrence logic.

## How

The same tagging as [BR-01](BR-01-patient-stages.md): a claim whose `(code_type, code)` is in the `Tx` list is a `Tx`
claim. First occurrence, exclusions, the same-day rank and the minimum age all apply as in BR-01.

**Example.** Patient P3: RX OZEMPIC on 1 Mar, RX REZDIFFRA on 1 Jul gives `Tx = 1 Mar`, `R = 1 Jul`, so Tx→R takes
122 days. Patient P4: RX REZDIFFRA on 5 May only gives `Tx = R = 5 May`, so Tx→R takes 0 days.

## Checks

* `Rezdiffra patients are a subset of treated patients (BR-02)` in M2a-02. It fails if someone removes Rezdiffra from the
  `Tx` list.

## Change it

Add rows to `stage_codes.csv` with `stage = Tx` (in production: NDC codes with `code_type = NDC` or the claims'
drug-code type), and raise `code_list_version`. Re-run M2a and everything downstream: `make run`, or the
orchestrator in Fabric.

**Open question:** which GLP-1 / GIP products, and should SGLT2 inhibitors or pioglitazone count?
