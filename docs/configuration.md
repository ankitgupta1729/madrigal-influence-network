# Configuration

All behaviour that a business user or an operator might change lives in `config/`. The code holds no thresholds,
weights, windows, code lists, table names or paths. `renewal.config.load_config(env, config_dir, overrides)` merges
three layers, last wins:

1. `config/pipeline.yaml`: shared settings.
2. `config/environments/<env>.yaml`: storage and platform (local, fabric, …). It may also override `run`, `input`,
   `phase1` or any task (`tasks: {c4: {alpha: 0.01}}`).
3. `overrides` (the notebook parameter `overrides_json`, or `scripts/run_pipeline.py --set a.b=c`): one-off
   experiments, recorded in the run summary.

The merged config is **validated** before anything runs. A validation error names the file and key.

## Files

| File | Holds | Typical change |
|---|---|---|
| `pipeline.yaml` | `run.as_of_date`, `run.data_end`, `run.min_cell_size`, `run.fail_on_check_failure`, `input.mode` (synthetic / source), `input.synthetic_seed`, storage defaults, Spark conf | New snapshot date each refresh |
| `environments/local.yaml` | local Delta folder (`.lakehouse`), `local[4]` Spark | — |
| `environments/fabric.yaml` | workspace, lakehouse names, `access` (path / catalog), schema | Your workspace name |
| `environments/fabric_production.template.yaml` | template for real data: `sources` (physical tables + column maps), `phase1.source: existing` | Copy, fill in, **keep private** |
| `tasks/phase1.yaml` | edge rules, damping, build vs existing | — |
| `tasks/m2a.yaml` | stage order and names, minimum age, windows, maturity groups, bootstrap runs, `code_list_version` | After BR-01 sign-off |
| `tasks/m3a.yaml` | BR-05 thresholds, lookback, handoff window, community method, permutation / bootstrap runs | After BR-05 sign-off |
| `tasks/c2.yaml` | elastography claim codes, categories, site-match thresholds, windows, linked-doctor mode, warm-up | — |
| `tasks/c4.yaml` | link rule, α, weak-tie and volume thresholds, distance, link-prediction weights, plan coverage, sensitivity grid, backtest horizon | After weights are agreed |
| `tasks/c3.yaml` | catchment km, demand window, factor weights, picks, bench, eligibility limits, community cap, stability runs | Each placement cycle |
| `reference/stage_codes.csv` | BR-01/02 code lists | New codes (raise `code_list_version`) |
| `reference/exclusion_codes.csv` | BR-01 exclusions | |
| `reference/specialties.csv` | specialty → group (ENDO / GIHEP / OTHER), same-day rank | New specialty values |
| `reference/test_types.csv` | BR-06 device test types | New device types |
| `reference/plan_requirements.csv` | plan requirement → allowed specialties | New Market Access wording |
| `reference/abbreviations.csv` | address / name abbreviations for site matching | |
| `tables.yaml` | every table (logical name → physical name, grain, internal flag, description) | New output table |
| `orchestration.yaml` | DAG activities, dependencies, timeouts, concurrency | New step |

## Validation rules (selection)

* Dates parse, and `data_end ≤ as_of_date`.
* `input.mode` ∈ {synthetic, source}; `storage.access` ∈ {local, path, catalog}.
* BR-05: 0 < `multi_second` < `single_top` ≤ 1, `near_tie_gap` in (0, 1), `min_claims` ≥ 1.
* C4: link-prediction weights add up to 1, 0 < α < 1, `link_rule` ∈ {shared, consecutive}.
* C3: the absolute factor weights add up to 1 and the overlap weight is ≤ 0.
* Every stage in `stage_order` has codes. Every DAG dependency exists. Community method ∈ {leiden, louvain}.

## Using the config in Fabric

The wheel carries a copy of `config/` (`renewal/_bundled_config`). To change settings in Fabric, rebuild and redeploy
(`make deploy`), or upload `config/` to OneLake (`scripts/fabric_deploy.py --upload-config`) and set the notebook
parameter `config_dir` to that `abfss://…/Files/config` path. No rebuild is needed.
