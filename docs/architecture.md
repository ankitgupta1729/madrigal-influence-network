# Architecture

## In one picture

```
                    config/ (YAML + CSV control files: every threshold, weight, window, code list, table name)
                                                   │
 notebooks/<task folder>/<step>.ipynb  ──calls──►  src/renewal  (one Python package = one wheel)
   thin: parameters → start → run → checks         ├─ foundation/  synthetic bronze, bronze→silver, phase-1 network
         → preview → finish → exit                 ├─ m2a/ m3a/ c2/ c4/ c3/   task logic (Spark heavy steps + driver maths)
                                                   ├─ graph.py stats.py utils.py spark_ops.py   shared, unit-tested maths
                                                   ├─ lakehouse.py   one way to read / write Delta tables
                                                   └─ runtime.py orchestration.py notebook.py steps.py
                                                   │
     OneLake (Fabric)  or  .lakehouse/ (local)     ▼
 ┌──────────────────────┐   ┌──────────────────────┐   ┌──────────────────────────────────────────┐
 │ lh_renewal_bronze    │──►│ lh_renewal_silver    │──►│ lh_renewal_gold                          │
 │ raw inputs (text)    │   │ typed, de-duplicated │   │ task outputs, *_display columns,         │
 │ + Files/code (wheel) │   │ + internal work      │   │ stat tests, checks, ops_run_log / checks │
 └──────────────────────┘   └──────────────────────┘   └──────────────────────────────────────────┘
                                                                      │
                                     scripts/export_tables.py → CSV → demo app (GitHub Pages)
```

## Design decisions (and why)

| Decision | Why | Alternative rejected |
|---|---|---|
| **Medallion: one lakehouse per layer** (bronze / silver / gold) | Separate permissions and retention per layer. Bronze can be shortcuts to source data, and gold is what consumers read. This is Microsoft's recommended Fabric pattern. | One lakehouse with prefixes: mixes raw patient data with published outputs |
| **Logic in a package, notebooks thin** | The same code runs in Fabric, locally, in CI and in unit tests. Code review happens on `.py` diffs, not notebook JSON. A fix is made once. | Logic in notebooks: untestable, duplicated, hard to review |
| **Notebooks generated** from `orchestration.yaml` + `notebook_specs.yaml` | 22 notebooks keep an identical, documented shape. Adding a step is a config change. CI fails if a notebook is stale. | Hand-edited notebooks drift apart |
| **Config in YAML/CSV, validated at load** | Business users can review thresholds and code lists. Changes need sign-off, not code. Invalid values (weights not adding up to 1, BR-05 thresholds out of order, unknown DAG dependencies) stop the run before any data is touched. | Constants in code |
| **Logical table names** (`gold.c4_partner_hubs`) resolved by `Lakehouse` | Storage can move (local folder, OneLake path, Spark catalog, another workspace) without touching task code. Writing an undeclared table is an error. | Hard-coded paths |
| **Spark for the heavy steps, pandas / numpy on the driver for graph maths** | Claims → visits → pairs is big and parallel. After aggregation, networks have hundreds to thousands of nodes, and exact solvers on the driver are faster and easier to check than distributed approximations. | GraphFrames: not in the Fabric runtime, approximate, harder to explain |
| **Code shipped as a wheel loaded with zip-import from OneLake** (`code_uri`) | Works in pipelines and `runMultiple` children (no `%pip` restart), with no Environment publish wait. The production alternative is a Fabric Environment with the wheel. | `%pip install` in every notebook: slow, and blocked in pipelines |
| **Idempotent overwrite writes + run stamps** | A retry never duplicates rows. Every row is traceable to a run and a code-list version. | Appends with dedup logic |
| **Checks as data** (`gold.ops_run_checks`) | A failure is stored and queryable, not just a red cell. `fail_on_check_failure` stops the DAG. | Asserts that vanish with the session |
| **Synthetic world with a fixed seed and planted patterns** | Public, runnable, testable with exact expected numbers. | Sample of real data: not allowed |

## Run flow of one notebook

1. **Parameters** (tagged): `env`, `config_dir`, `code_uri`, `run_id`, `as_of_date`, `workspace`, `overrides_json`.
2. **Load code**: copy the wheel from `code_uri` to local disk and put it on `sys.path`, or use the installed
   package or the local checkout.
3. `start_step()` loads and validates the config (pipeline + environment + overrides), gets Spark, builds the
   `Lakehouse` and starts the checks.
4. `run_step()` calls the step function in `renewal.steps.STEPS`.
5. `show_checks()`, `preview()`.
6. `finish_step()` appends `gold.ops_run_log` and `gold.ops_run_checks`, and raises if a check failed. Then, at top
   level on Fabric, `notebookutils.notebook.exit(exit_value)`.

## Orchestration

`config/orchestration.yaml` holds 21 activities with dependencies. On Fabric, `nb_99_run_all` turns it into a
`notebookutils.notebook.runMultiple` DAG (parallel where possible, `concurrency: 4`, per-cell timeout, retries). Locally,
`scripts/run_pipeline.py` runs the same DAG in one process, and `scripts/run_local_notebooks.py` runs the real notebooks
with papermill. A Fabric Data Pipeline can call `nb_99_run_all` on a schedule.

```
generate_bronze → bronze_to_silver ─┬─ phase1_network ─────────────┬──────────────┐
                                    ├─ m2a_01 → m2a_02 ─┬─ m2a_03  │              │
                                    │                   ├─ m2a_04 ◄┘              │
                                    │                   ├─ m3a_01 → m3a_02 → m3a_03 → m3a_04 ─┐
                                    ├─ c2_01 ─┬─ c2_02 ◄┘(m2a_02)                             │
                                    │         └─ c2_03 ◄ phase1 ── c2_04 ◄ c2_02             │
                                    ├─ c4_01 → c4_02 ◄ (m2a_02, m3a_01) → c4_03 → c4_04       │
                                    └──────────────────────── c3_01 ◄ (c2_04, m3a_04, m2a_02, phase1) → c3_02
```

## Repository layout

```
config/                 control files (see configuration.md)
  pipeline.yaml         run dates, storage, input mode, Spark settings
  environments/         local.yaml, fabric.yaml, fabric_production.template.yaml
  tasks/                phase1, m2a, m3a, c2, c4, c3 thresholds / weights / windows
  reference/            code lists and mappings (CSV)
  tables.yaml           every table: layer, name, grain, internal flag, description
  orchestration.yaml    the notebook DAG
src/renewal/            the package (see the module docstrings)
notebooks/              generated Fabric notebooks, one folder per task + 99_orchestration
scripts/                run, export, build, package, deploy, generate notebooks / data dictionary
data/synthetic/         the synthetic inputs as CSV (same seed as nb_00)
outputs/gold/           every gold table of a reference run as CSV (synthetic)
docs/                   this documentation
tests/                  unit, Spark integration and notebook tests
```
