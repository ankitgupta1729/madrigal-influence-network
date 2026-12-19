# BR-06 · Velacur test types

| | |
|---|---|
| Status | **Proposed** |
| Owner | Madrigal; implemented in C2-01.1 |
| Used by | C2-01 (profile, capture rate), C2-02 (lagged association), C2-04 / C3 (demand) |
| Control files | `config/reference/test_types.csv` (type → category), `config/tasks/c2.yaml` (`nit_category`, `unknown_category`, `elastography_claim_codes`) |
| Code | `src/renewal/c2/pipeline.py` → `tagged_tests()`, `profile_capture()` |

## What

Each device test's `test_type` is mapped to a **category**:

| test_type | category |
|---|---|
| VCTE, SWE | NIT elastography |
| FIB-4, ELF | Blood test |
| anything else | `Unknown (flag for BR-06)` |

Only the `nit_category` (NIT elastography) is compared with claims. The claims side is the elastography procedure
codes in `elastography_claim_codes` (PX 91200).

## Why

* **Compare like with like.** The capture rate is claims tests ÷ device tests. A blood test on the device feed has no
  elastography claim, so mixing categories would make capture look low for the wrong reason.
* **Flag, never drop.** A new or misspelt type (for example "vcte " or "MRE") must be visible. Dropping it would make
  test volumes look lower, and nobody would know why. Unknown types are counted under their own category, and a
  check records how many there are, so the mapping can be fixed in the CSV.
* **A CSV, not code.** The device vendor may add types at any time. Business users can maintain the list.

## How

Left-join the device tests to `test_types.csv`. Types with no match get `unknown_category`. The profile counts tests by
(category, type, device, month). Capture uses only `nit_category` tests at sites matched to an HCO, see
[matching](../methods/matching.md).

## Checks

* "every test has a category (unknown types flagged, not dropped)": profile total = tests read (hard check).

## Change it

Add rows to `test_types.csv`. If a new claims code also counts as elastography, add it to `elastography_claim_codes`.
