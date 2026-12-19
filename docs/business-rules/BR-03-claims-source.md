# BR-03 · Claims source and what a "link" between doctors means

| | |
|---|---|
| Status | **Proposed** (decision DA-01: stay on Forian or add Purple Lab) |
| Owner | Madrigal, with the engagement lead |
| Used by | M3a-01 (claim share per HCO), C4-02 (doctor-to-doctor links), phase-1 network |
| Control files | `config/environments/<env>.yaml` → `sources` (which table and columns feed bronze); `config/tasks/c4.yaml` → `link_rule` |
| Code | `src/renewal/foundation/medallion.py` (`read_bronze`), `src/renewal/c4/pipeline.py` (`build_links`) |

## What

The claims source decides two things:

1. **One doctor per claim.** Forian-style data carries one NPI per claim and often no facility. Purple Lab-style data
   carries several roles (referring, rendering, billing) and the facility.
2. **A link is shared patients, not a referral.** With one doctor per claim, nobody can see who *sent* a patient to
   whom. The pipeline therefore links two doctors when they **saw the same patient** in the window, and records who
   saw the patient first (`endo_first`, `gi_first`, `same_day`) as a hint of direction, never as proof.

## Why

* A shared-patient link is the strongest relationship one-NPI-per-claim data can support. Calling it a "referral" would
  be a false claim. That is not allowed in field materials ([GR-06](GR-06-observed-vs-inferred.md)), so every C4 output
  says `evidence_type = "shared patients (not referrals)"`.
* The direction counts are kept because they still help. An endo who saw 9 of 10 shared patients first probably sends
  patients to that GI. The C4 guide shows the counts next to the link, so a reviewer can judge.
* Two link rules are available because they answer slightly different questions:
  * `shared` (default for C4): every pair of doctors who saw the patient in the window. It matches "do these doctors
    share patients?".
  * `consecutive`: only doctors who are next to each other in the patient's first-visit order, on different days. This is
    the phase-1 hand-off rule. It is stricter and closer to a referral path.
* Patients seen by more than `max_hcp_per_patient` doctors are dropped from link building. A patient with 150 doctors
  (for example a long hospital stay) would create 11,000 meaningless pairs.
* Missing facilities (Forian) mean M3a-01 claim shares use the claim's `facility_id` where there is one. When there is
  none, the claim is kept as "unknown facility" and counted in the reconciliation. It is never guessed.

## How

* Bronze is read through `sources` in the environment file. Each logical input (claims, doctors, …) names a physical
  table and a column map, so switching to Purple Lab means editing a YAML file, not code
  (`config/environments/fabric_production.template.yaml`).
* `build_links` (Spark): first visit per (patient, doctor), then either the self-join on patient (`shared`) or a
  `LEAD` window (`consecutive`), then the pair counts.

**Example.** Patient P5 sees endo E1 on 3 Feb, GI G1 on 20 Feb and GI G2 on 20 Feb.
`shared` gives the links E1–G1 (E1 first), E1–G2 (E1 first) and G1–G2 (same day).
`consecutive` (ordered by date, then NPI) gives E1→G1, and drops G1→G2 because it is the same day.

## Checks

* C4: "no self-links or duplicate pairs", "observed links all have shared patients and evidence dates".
* M3a: "claims in = used + excluded" (unknown facilities are counted, not lost).

## Change it

* Switch the source: fill in `sources` in your environment file (copy `fabric_production.template.yaml`, keep it out of
  public repositories) and set `input.mode: source`.
* Switch the link rule: `link_rule: consecutive` in `config/tasks/c4.yaml`. The C4 sensitivity and backtest tables
  show the effect.
