# CLAUDE.md: how to work in this repository

Madrigal renewal analytics for Microsoft Fabric: five tasks (M2a funnel, M3a HCO flow, C2 testing, C4 partnerships,
C3 placement) as a Python package (`src/renewal`) run by thin, generated Fabric notebooks (`notebooks/`) over
bronze / silver / gold Delta lakehouses. All data in this repository is synthetic.

## Rules

1. **No hard-coded values.** Thresholds, weights, windows, code lists, table names and paths belong in `config/`
   (YAML / CSV). Read them through `rt.cfg.task("<task>")`, `rt.cfg.ref("<csv>")` and `rt.cfg.run`. Add a validation
   rule in `renewal/config.validate` for every new setting that can be wrong.
2. **Tables by logical name only:** `rt.read("silver.claims")`, `rt.write(df, "gold.x")`. Declare every new table in
   `config/tables.yaml` (grain, description, `internal: true` if patient-level).
3. **Never put patient-level columns in a non-internal table** (GR-03). `Lakehouse.write` refuses it.
4. **Notebooks are generated.** Edit `notebooks/notebook_specs.yaml`, `config/orchestration.yaml` or
   `scripts/generate_notebooks.py`, then run `make notebooks`. Never hand-edit a `.ipynb` under `notebooks/`.
5. **Every step records checks** (`rt.checks.add(name, ok, detail, hard=...)`) and counts the rows it drops.
6. **Business rules** are documented in `docs/business-rules/`. If you change a rule's behaviour, update its doc
   (what / why / how / where / checks) in the same change.
7. **Synthetic data only.** Never add real workspace, lakehouse or table names, people's names or credentials.
   Production settings go in a private copy of `config/environments/fabric_production.template.yaml`. Secrets go in
   `.env` (git-ignored).
8. Heavy row-level work in Spark. Small aggregated graph or statistics work may run in pandas / numpy on the driver.
   Never `toPandas()` a patient-level table.

## Commands

```bash
make install          # editable install with local Spark/Delta, Leiden, test tools (needs Java 17+)
make run              # whole DAG in one process on local Delta (.lakehouse/) - about 4 min
make test-unit        # fast tests
make test-spark       # full pipeline + comparison with tests/expected/
make test-notebooks   # papermill run of every generated notebook
make lint             # ruff + notebook freshness
make deploy-dry       # print the fab commands for a Fabric deploy
```

One step only (upstream tables must exist): `python scripts/run_pipeline.py --only c4_03_gaps_candidates`.
Try a setting without editing files: `python scripts/run_pipeline.py --only c4 --set tasks.c4.alpha=0.01`.

## Where things are

* Step functions: `src/renewal/<task>/pipeline.py`, registered in `src/renewal/steps.py`.
* Pure maths: `src/renewal/graph.py`, `stats.py`, `m3a/br05.py`, `c4/core.py`, `c3/core.py` (unit-tested).
* Storage and runtime: `lakehouse.py`, `runtime.py`. Notebook helpers: `notebook.py`. DAG: `orchestration.py`.
* Docs: `docs/fabric-setup.md` (connect and run in Fabric), `docs/tasks/`, `docs/methods/`, `docs/business-rules/`.

## Working against Fabric

See `docs/fabric-setup.md`, section 6: the Fabric Data Engineering VS Code extension's Claude Code integration, or the
Fabric notebook toolkit (`fntk init --agent claude`). Run notebooks with `env="fabric"` and the `code_uri` printed by
`make deploy`.
