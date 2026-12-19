# GR-03 · Aggregate-only outputs (no patient rows in published tables)

| | |
|---|---|
| Declared in | `config/tables.yaml` → `internal: true` for patient-level tables |
| Enforced by | `renewal.lakehouse.Lakehouse.write` (refuses), C4-04 check, C2-04 check, `scripts/export_tables.py` (skips internal) |

## What

Tables with one row per patient (`silver.claims`, `silver.patients`, `silver.m2a_episodes`, `silver.m2a_stage_table`,
`silver.m3a_steps`, `silver.c4_visits`, bronze inputs) are marked `internal: true`. A table that is **not** internal
must not contain a patient-level column (`patient_id`, or any name in `renewal.utils.PATIENT_COLUMNS`). The write
fails if it does. Previews and exports skip internal tables.

## Why

* SOW 3 data controls: analysis outputs that leave the analytics team must be aggregated. Device data has no
  patient tokenization yet, so device tests must not be linked to claims patients (C2 works at site level only).
* Enforcing it in the one function that writes every table means a new step cannot forget it.
* Marking tables in `tables.yaml` documents the sensitivity of every table in one reviewable place. The data
  dictionary shows it.

## How

`Lakehouse.write(df, logical)` looks up the table. If `internal` is false and a patient column is present, it raises
`ValueError` before writing anything. Gold tables hold counts, rates, scores and doctor- or HCO-level rows only.
