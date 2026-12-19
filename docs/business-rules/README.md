# Business rules and guardrails

The pipeline uses two kinds of rules:

* **Business rules (BR-xx)** say what the data *means*: which claims make a patient "tested", which hospital a
  doctor belongs to, which device tests count. Madrigal owns them. SOW 3 says an agreed definition can only change
  with written approval, so each rule is written down, versioned and kept in a control file, not in code.
* **Guardrails (GR-xx)** say what the outputs are *allowed to do*: hide small counts, never publish patient rows,
  never call an association a cause, keep inferred links apart from observed ones. They come from SOW 3's data
  controls and the Legal / Privacy / Compliance review. The code enforces them with checks that stop a run.

Every rule below has the same sections. **What** gives the rule in one paragraph. **Why** gives the reasoning and the
alternatives that were rejected. **How** lists the exact steps and shows a worked example. **Where** names the code,
config and output columns. **Checks** names the tests that enforce the rule. **Change it** says what to edit and
who signs off.

## Business rules

| ID | Rule | Status | Used by | Control file |
|---|---|---|---|---|
| [BR-01](BR-01-patient-stages.md) | Patient stages: tested → diagnosed → treated → Rezdiffra, by code list, first occurrence, exclusions | Proposed | M2a, M3a, C2, C3, C4 | `config/reference/stage_codes.csv`, `exclusion_codes.csv`, `config/tasks/m2a.yaml` |
| [BR-02](BR-02-therapy-definition.md) | What counts as "started on therapy" (GLP-1s and Rezdiffra) | Proposed | M2a, C2, C3 | `config/reference/stage_codes.csv` (stage `Tx`) |
| [BR-03](BR-03-claims-source.md) | Claims source: one doctor per claim (Forian) vs several roles (Purple Lab); shared patients ≠ referrals | Proposed | M3a, C4 | `config/environments/*.yaml` (`sources`), `config/tasks/c4.yaml` (`link_rule`) |
| [BR-04](BR-04-patient-classification.md) | Which patients count: model segments, or the rule-based fallback | Proposed | M2a (and everything downstream) | `config/reference/*.csv`, `config/tasks/m2a.yaml` (`min_age`) |
| [BR-05](BR-05-primary-hco.md) | Primary HCO by claim share; shared doctors flagged, not split | Proposed | M3a, C3, C4 | `config/tasks/m3a.yaml` |
| [BR-06](BR-06-test-types.md) | Velacur test types and categories; unknown types flagged | Proposed | C2, C3 | `config/reference/test_types.csv`, `config/tasks/c2.yaml` |

## Guardrails

| ID | Guardrail | Enforced in |
|---|---|---|
| [GR-01](GR-01-small-cell-suppression.md) | Counts 1–10 are shown as `<11` in every `*_display` column | `run.min_cell_size`; `utils.suppress`; C4-04 checks |
| [GR-02](GR-02-association-not-causation.md) | Associations only; no doctor performance labels; no causal wording | report text, notes columns, docs |
| [GR-03](GR-03-aggregate-only-outputs.md) | No patient-level column in a published (non-internal) table | `Lakehouse.write` refuses; `tables.yaml internal` |
| [GR-04](GR-04-synthetic-data-only.md) | This repository holds synthetic data only; real names and secrets stay out | `.gitignore`, `*.template.yaml`, `input.mode` |
| [GR-05](GR-05-data-controls-and-reconciliation.md) | Every output carries as-of date, run id, code-list version; rows in = rows kept + rows dropped | `Runtime.stamp`, reconciliation tables, `ops_run_*` |
| [GR-06](GR-06-observed-vs-inferred.md) | Observed links and inferred suggestions are labelled and stored apart; a shared hospital alone is never a partnership | C4-02/03/04 |
| [GR-07](GR-07-human-approval-and-field-gate.md) | Nothing reaches the field before Legal / Privacy / Compliance sign-off; every placement is approved by a person | C3 decision log, C4 evidence pack |

## Rule lifecycle

1. **Proposed.** The value is in the control file with a `# PROPOSED` comment, and the outputs are produced with it.
2. **Agreed.** Madrigal approves it in writing at the monthly governance call (OPS-04). Then change the comment to
   `# AGREED <date>` and, for code lists, raise `code_list_version` (for example `BR01_v1` → `BR01_v2`). Every output
   row carries that version, so old and new results are never mixed up.
3. **Changed.** Open a pull request that edits only the control file, with the approval attached. CI re-runs the whole
   pipeline on synthetic data. The sensitivity tables (C4, C3, M3a) show how much the change moves the results.

Nothing in `src/` needs to change when a threshold, window, weight or code list changes. If it seems to, the value
is hard-coded by mistake: please open an issue.
