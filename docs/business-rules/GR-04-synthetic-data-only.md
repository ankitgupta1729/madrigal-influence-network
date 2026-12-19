# GR-04 · Synthetic data only in this repository

| | |
|---|---|
| Where | `input.mode: synthetic` (default), `src/renewal/synthetic/`, `.gitignore`, `config/environments/*.template.yaml` |

## What

Every doctor, hospital, patient, plan, device and number in this repository is **invented** by a seeded generator
(`input.synthetic_seed`). Real workspace, lakehouse and table names, people's names and credentials are never committed.
Production settings live in a copy of `config/environments/fabric_production.template.yaml` that you keep out of
public repositories. Secrets live in `.env`, which is git-ignored. Only `.env.example` with placeholders is committed.

## Why

* The repository is public so the pipeline can be reviewed, run and demonstrated without access to Madrigal's data.
* A fixed seed gives identical data on every run, so tests can assert exact numbers and any change in output is
  caused by a code or config change.
* The synthetic world plants known patterns (shared doctors, endo–GI partnerships, unknown device types, duplicate
  claims, invalid NPIs, under-age patients, exclusion codes), so every rule and check is exercised.

## How

`nb_00_generate_synthetic_bronze` runs only when `input.mode = synthetic` (the orchestrator skips it otherwise). With
`input.mode = source`, silver reads your real tables through the `sources` map instead.
