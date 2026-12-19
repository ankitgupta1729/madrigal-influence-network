# Madrigal renewal analytics on Microsoft Fabric

Production-style **Microsoft Fabric** implementation of five analytics tasks (**M2a, M3a, C2, C4, C3**) on fully
**synthetic** data: PySpark + Delta in a **bronze / silver / gold** medallion layout, one notebook per step in a
folder per task, every threshold in control files, documented business rules and methods, and tests from unit
level up to running every notebook end to end.

> All doctors, hospitals, patients, plans and devices in this repository are invented. No real data, infrastructure
> names or credentials are included ([GR-04](docs/business-rules/GR-04-synthetic-data-only.md)).

## Links

| | |
|---|---|
| **Demo app (end to end)** | https://ankitgupta1729.github.io/madrigal-influence-demo/ |
| **Connect to Fabric and run** | [docs/fabric-setup.md](docs/fabric-setup.md): VS Code extension, credentials (user or service principal), deploy, run, Claude Code |
| Architecture | [docs/architecture.md](docs/architecture.md) |
| Configuration | [docs/configuration.md](docs/configuration.md) |
| Business rules and guardrails | [docs/business-rules/](docs/business-rules/README.md): BR-01 … BR-06, GR-01 … GR-07, with what / why / how |
| Methods | [statistics](docs/methods/statistics.md) · [graph algorithms](docs/methods/graph-algorithms.md) · [entity matching](docs/methods/matching.md) · [placement optimisation](docs/methods/optimisation.md) |
| Data dictionary | [docs/data-dictionary.md](docs/data-dictionary.md) |
| Testing | [docs/testing.md](docs/testing.md) |

### Per task

| Task | Question | App screen | How it works | Task doc | Notebooks |
|---|---|---|---|---|---|
| **M2a** HCP pathway funnel | Where do patients stall between testing and Rezdiffra? | [/funnel](https://ankitgupta1729.github.io/madrigal-influence-demo/funnel/) | [/funnel/how-it-works](https://ankitgupta1729.github.io/madrigal-influence-demo/funnel/how-it-works/) | [docs/tasks/m2a.md](docs/tasks/m2a.md) | [notebooks/m2a_funnel](notebooks/m2a_funnel) |
| **M3a** HCO patient flow | How do patients move between hospitals? | [/hco-flow](https://ankitgupta1729.github.io/madrigal-influence-demo/hco-flow/) | [/hco-flow/how-it-works](https://ankitgupta1729.github.io/madrigal-influence-demo/hco-flow/how-it-works/) | [docs/tasks/m3a.md](docs/tasks/m3a.md) | [notebooks/m3a_hco_flow](notebooks/m3a_hco_flow) |
| **C2** Velacur testing network | Where is testing, how much do claims see, does it lead to treatment? | [/testing](https://ankitgupta1729.github.io/madrigal-influence-demo/testing/) | [/testing/how-it-works](https://ankitgupta1729.github.io/madrigal-influence-demo/testing/how-it-works/) | [docs/tasks/c2.md](docs/tasks/c2.md) | [notebooks/c2_testing](notebooks/c2_testing) |
| **C4** Endo → GI/Hep partnerships | Who are the partner hubs, which endos have gaps, who could partner? | [/partnership](https://ankitgupta1729.github.io/madrigal-influence-demo/partnership/) | [/partnership/how-it-works](https://ankitgupta1729.github.io/madrigal-influence-demo/partnership/how-it-works/) | [docs/tasks/c4.md](docs/tasks/c4.md) | [notebooks/c4_partnerships](notebooks/c4_partnerships) |
| **C3** Fixed device placement | Where should the next devices go? | [/placement](https://ankitgupta1729.github.io/madrigal-influence-demo/placement/) | [/placement/how-it-works](https://ankitgupta1729.github.io/madrigal-influence-demo/placement/how-it-works/) | [docs/tasks/c3.md](docs/tasks/c3.md) | [notebooks/c3_placement](notebooks/c3_placement) |
| Platform | Synthetic bronze, bronze → silver, phase-1 network | — | — | [architecture](docs/architecture.md) | [notebooks/00_platform](notebooks/00_platform) |
| Orchestration | Run everything in dependency order | — | — | [fabric-setup §4](docs/fabric-setup.md#4-run-the-notebooks-from-vs-code-fabric-data-engineering-extension) | [notebooks/99_orchestration](notebooks/99_orchestration) |

## Quick start

### Run in Microsoft Fabric (VS Code)

```bash
git clone https://github.com/ankitgupta1729/madrigal-influence-network.git
```

```bash
cd madrigal-influence-network && python -m venv .venv && source .venv/bin/activate && pip install -e ".[dev]" ms-fabric-cli
```

```bash
fab auth login
```

```bash
make deploy
```

`make deploy` creates the three lakehouses, uploads the code wheel and imports the 22 notebooks into task folders.
Set your workspace name first in `config/environments/fabric.yaml`. Then, in VS Code with the
**Fabric Data Engineering** extension: sign in → select the workspace → download `nb_99_run_all` → kernel
**Microsoft Fabric Runtime** → set `env="fabric"` and the printed `code_uri` → **Run All**. All the details, including
service-principal credentials and Claude Code, are in **[docs/fabric-setup.md](docs/fabric-setup.md)**.

### Run locally (no Fabric needed)

Needs Python 3.10+ and Java 17+.

```bash
make install
```

```bash
make run
```

`make run` runs the whole pipeline on local Delta tables in `.lakehouse/` (about 4 minutes). Then:

```bash
make export
```

```bash
make run-notebooks
```

`make export` writes the gold tables to `outputs/gold/*.csv`. `make run-notebooks` executes the real notebooks with
papermill.

## What is in the box

```
config/          every setting: pipeline, environments, task thresholds, reference code lists, tables, DAG
src/renewal/     the package: foundation (bronze/silver/phase 1), m2a, m3a, c2, c4, c3, graph, stats, lakehouse, runtime
notebooks/       22 generated Fabric notebooks: 00_platform, m2a_funnel, m3a_hco_flow, c2_testing,
                 c4_partnerships, c3_placement, 99_orchestration
scripts/         run_pipeline, run_local_notebooks, export_tables, build_wheel, build_fabric_items,
                 fabric_deploy, generate_notebooks, make_data_dictionary
data/synthetic/  the synthetic inputs as CSV (claims, doctors, HCOs, patients, device tests, areas, plans, ...)
outputs/gold/    the gold outputs of a reference run as CSV
docs/            setup, architecture, configuration, business rules, methods, tasks, data dictionary, testing
tests/           unit, Spark integration (vs expected outputs) and notebook end-to-end tests
```

**Medallion layers:** `lh_renewal_bronze` (raw inputs) → `lh_renewal_silver` (typed, de-duplicated, internal
patient-level work tables) → `lh_renewal_gold` (task outputs with suppressed display columns, statistical tests,
checks, run log).

## Reference results (synthetic)

| Task | Headline |
|---|---|
| M2a | 2,464 patient episodes; T→R within 180 days 14.1% (95% CI 12.5–15.9%) on observed denominators |
| M3a | 100 doctors mapped (67 single, 32 shared, 1 unaffiliated); 3 HCO communities, modularity 0.665 (p = 0.002) |
| C2 | 1,941 device tests, capture rate 69%, 5 of 6 sites matched automatically |
| C4 | 10 partner hubs; 6 weak + 5 isolated endos; 22 inferred suggestions; backtest AUC 0.90 |
| C3 | Picks H10, H3, H2 + bench of 4; no improving swap |

## Guides

Longer illustrated guides (worked examples, figures, simulations, statistical tests) for each task. They are Claude
artifacts that open for the owner's account; the public *how it works* pages above cover the same ground.

| Task | Guide |
|---|---|
| C4 | https://claude.ai/artifact/JAutcD4czdDZHctzejjKvd |
| M2a | https://claude.ai/artifact/DEHju63RP1ZzjzzbhZKW5u |
| M3a | https://claude.ai/artifact/UhYJJxGspV1XrW4zbGdx1Y |
| C2 | https://claude.ai/artifact/5vmb2jR8juH7Lonbo1HavW |
| C3 | https://claude.ai/artifact/1iAkmK75kRDaVJNaZahdLF |

## Licence

MIT. Synthetic data generated by `src/renewal/synthetic/world.py`.
