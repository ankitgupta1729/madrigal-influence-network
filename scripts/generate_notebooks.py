#!/usr/bin/env python
"""Generate every Fabric notebook from config/orchestration.yaml + notebooks/notebook_specs.yaml.

    python scripts/generate_notebooks.py            # writes notebooks/<folder>/<name>.ipynb (+ the orchestrator)
    python scripts/generate_notebooks.py --check    # exit 1 if a committed notebook differs from what would be generated

All notebooks share one shape (header, parameters, load code, run, checks, preview, finish), so a change to that shape
is made once here. The task logic lives in the renewal package, never in the notebooks.
"""
from __future__ import annotations

import argparse
import json
import os
import sys

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NB_DIR = os.path.join(ROOT, "notebooks")
REPO_URL = "https://github.com/ankitgupta1729/madrigal-renewal-fabric"

METADATA = {
    "kernel_info": {"name": "synapse_pyspark"},
    "kernelspec": {"name": "synapse_pyspark", "display_name": "Synapse PySpark", "language": "Python"},
    "language_info": {"name": "python"},
    "microsoft": {"language": "python", "language_group": "synapse_pyspark"},
}

RULE_DOCS = {
    "BR-01": "BR-01-patient-stages.md", "BR-02": "BR-02-therapy-definition.md", "BR-03": "BR-03-claims-source.md",
    "BR-04": "BR-04-patient-classification.md", "BR-05": "BR-05-primary-hco.md", "BR-06": "BR-06-test-types.md",
    "GR-01": "GR-01-small-cell-suppression.md", "GR-02": "GR-02-association-not-causation.md",
    "GR-03": "GR-03-aggregate-only-outputs.md", "GR-04": "GR-04-synthetic-data-only.md",
    "GR-05": "GR-05-data-controls-and-reconciliation.md", "GR-06": "GR-06-observed-vs-inferred.md",
    "GR-07": "GR-07-human-approval-and-field-gate.md",
}
METHOD_DOCS = {
    "pagerank": "graph-algorithms.md#pagerank", "personalised-pagerank": "graph-algorithms.md#personalised-pagerank",
    "eigenvector": "graph-algorithms.md#eigenvector-centrality", "hits": "graph-algorithms.md#hits-hubs-and-authorities",
    "betweenness": "graph-algorithms.md#betweenness", "leiden": "graph-algorithms.md#communities-leiden--louvain",
    "modularity-permutation": "statistics.md#modularity-permutation-test", "hhi": "graph-algorithms.md#hhi",
    "disparity-filter": "graph-algorithms.md#disparity-filter-backbone",
    "link-prediction": "graph-algorithms.md#link-prediction-adamic-adar-jaccard",
    "wilson": "statistics.md#wilson-interval", "kaplan-meier": "statistics.md#kaplan-meier",
    "log-rank": "statistics.md#log-rank-test", "chi-square-fisher": "statistics.md#chi-square-and-fisher-exact-test",
    "bootstrap": "statistics.md#bootstrap", "poisson-bootstrap": "statistics.md#poisson-bootstrap",
    "poisson-exact": "statistics.md#exact-poisson-interval", "mann-whitney": "statistics.md#mann-whitney-u",
    "spearman": "statistics.md#spearman-rank-correlation", "auc": "statistics.md#auc-and-precisionk",
    "fuzzy-matching": "matching.md#token-set-ratio", "empirical-bayes": "statistics.md#empirical-bayes-shrinkage",
    "z-score": "optimisation.md#z-scores-and-the-composite", "greedy-max-coverage": "optimisation.md#greedy-maximum-coverage",
}

PARAMS = '''# Parameters (Fabric pipelines and notebookutils.notebook.run / runMultiple override these). Empty = default.
env = ""             # "" = auto: "fabric" inside Fabric, "local" elsewhere (config/environments/<env>.yaml)
config_dir = ""      # "" = config bundled in the renewal wheel (or the repo's config/ in a local checkout)
code_uri = ""        # OneLake path of the renewal wheel, e.g. abfss://<ws>@onelake.dfs.fabric.microsoft.com/lh_renewal_bronze.Lakehouse/Files/code/renewal-1.0.0-py3-none-any.whl ("" = already installed)
run_id = ""          # "" = a new run id (the orchestrator passes one id to every notebook)
as_of_date = ""      # "" = run.as_of_date in config/pipeline.yaml (YYYY-MM-DD)
workspace = ""       # "" = storage.workspace in the environment file
overrides_json = ""  # JSON merged on top of the config, e.g. {"tasks": {"c4": {"alpha": 0.01}}}'''

BOOTSTRAP = '''import os
import sys

if code_uri:   # load the renewal package straight from its wheel (zip import: no %pip, works in pipelines)
    _local = os.path.join("/tmp/renewal_code", os.path.basename(code_uri))
    os.makedirs(os.path.dirname(_local), exist_ok=True)
    try:
        import notebookutils
        notebookutils.fs.cp(code_uri, "file:" + _local, False)
    except ImportError:   # not on Fabric: code_uri is a local file
        import shutil
        shutil.copy(code_uri, _local)
    if _local not in sys.path:
        sys.path.insert(0, _local)
    for _m in [m for m in list(sys.modules) if m == "renewal" or m.startswith("renewal.")]:
        del sys.modules[_m]

try:
    import renewal
except ImportError:   # local checkout without `pip install -e .`: use <repo>/src
    _d = os.getcwd()
    while _d != os.path.dirname(_d) and not os.path.isdir(os.path.join(_d, "src", "renewal")):
        _d = os.path.dirname(_d)
    sys.path.insert(0, os.path.join(_d, "src"))
    import renewal

print("renewal", renewal.__version__, "from", os.path.dirname(renewal.__file__))'''


def md(text: str) -> dict:
    return {"cell_type": "markdown", "metadata": {}, "source": text.strip("\n").splitlines(keepends=True)}


def code(text: str, tags: list[str] | None = None) -> dict:
    meta = {"tags": tags} if tags else {}
    return {"cell_type": "code", "execution_count": None, "metadata": meta, "outputs": [],
            "source": text.strip("\n").splitlines(keepends=True)}


def notebook(cells: list[dict], name: str = "nb") -> dict:
    for i, c in enumerate(cells):          # stable cell ids (nbformat 4.5): same input -> byte-identical notebook
        c["id"] = f"{name[:40]}-{i:02d}"
    return {"nbformat": 4, "nbformat_minor": 5, "metadata": METADATA, "cells": cells}


def table_list(names: list[str], tables: dict) -> str:
    if not names:
        return "_none_"
    out = []
    for n in names:
        layer, key = n.split(".", 1)
        meta = tables[layer][key]
        flag = " · internal (patient-level)" if meta.get("internal") else ""
        out.append(f"`{n}` — {meta['description']}{flag}")
    return "<br>".join(out)


def header(name: str, spec: dict, act: dict, tables: dict, deps: list[str]) -> str:
    rel = "../.."
    rules = ", ".join(f"[{r}]({rel}/docs/business-rules/{RULE_DOCS[r]})" for r in spec["rules"]) or "_none_"
    methods = ", ".join(f"[{m}]({rel}/docs/methods/{METHOD_DOCS[m]})" for m in spec["methods"]) or "_none_"
    docs = ", ".join(f"[{d.split('/')[-1]}]({rel}/{d})" for d in spec["docs"])
    how = "\n".join(f"{i}. {s}" for i, s in enumerate(spec["how"], 1))
    after = ", ".join(f"`{d}`" for d in deps) or "_nothing (first step)_"
    return f"""# {spec['title']}

**What.** {spec['what']}

**Why.** {spec['why']}

**How.**
{how}

| | |
|---|---|
| Reads | {table_list(spec['reads'], tables)} |
| Writes | {table_list(spec['writes'], tables)} |
| Runs after | {after} |
| Business rules / guardrails | {rules} |
| Methods | {methods} |
| Docs | {docs} |

**Run it.** In Fabric: open the notebook and *Run all*, or run `nb_99_run_all` (the whole DAG). In VS Code (Fabric Data
Engineering extension): select the *Microsoft Fabric Runtime* kernel and run. Locally: `make run` or
`python scripts/run_local_notebooks.py --only {name}`. Settings live in `config/` — never edit values in this notebook.
The logic is in `src/renewal/` ({REPO_URL}); this notebook only calls it."""


def step_notebook(name: str, spec: dict, act: dict, tables: dict, deps: list[str]) -> dict:
    return notebook([
        md(header(name, spec, act, tables, deps)),
        md("## 1 · Parameters\nTagged `parameters`: a pipeline or the orchestrator overrides them."),
        code(PARAMS, ["parameters"]),
        md("## 2 · Load the code\nFrom the wheel in OneLake (`code_uri`), the Fabric environment, or the local checkout."),
        code(BOOTSTRAP),
        md("## 3 · Run the step\n`start_step` loads and validates the config, opens Spark and the lakehouses, and stamps "
           "every table written with `as_of_date`, `run_id` and `code_list_version`."),
        code(f'''from renewal.notebook import finish_step, preview, run_step, show_checks, start_step

STEP = "{name}"
rt = start_step(STEP, env, config_dir, run_id, as_of_date, workspace, overrides_json)
summary = run_step(rt)
print({{k: v for k, v in rt.summary.items() if k != "tables_written"}})'''),
        md("## 4 · Checks\nEvery check is also appended to `gold.ops_run_checks`. A failed check stops the run in step 6 "
           "(`run.fail_on_check_failure`)."),
        code("checks = show_checks(rt)"),
        md("## 5 · Preview the main output"),
        code(f'preview(rt, "{spec["preview"]}")'),
        md("## 6 · Finish\nWrites `gold.ops_run_log` and returns the exit value the orchestrator reads."),
        code("exit_value = finish_step(rt)\nprint(exit_value)"),
        code('''from renewal.runtime import on_fabric

if on_fabric():   # top level, never inside try/except
    import notebookutils
    notebookutils.notebook.exit(exit_value)'''),
    ], name)


def orchestrator_notebook(acts: list[dict]) -> dict:
    rows = "\n".join(f"| {a['name']} | `{a['path']}` | {a['folder']} | {', '.join(a['dependencies']) or '—'} |"
                     for a in acts)
    head = f"""# 99 · Run the whole pipeline (orchestrator)

**What.** Runs every notebook in dependency order with one `run_id`: on Fabric with
`notebookutils.notebook.runMultiple` (independent steps in parallel, `concurrency` in `config/orchestration.yaml`),
locally in one Python process.

**Why.** One entry point for a scheduled refresh, a Fabric pipeline or a demo; the DAG lives in one control file, so
adding a step never means editing this notebook.

**How.**
1. Load the config and build the DAG (`renewal.orchestration.fabric_dag`).
2. Run it; each child notebook gets the same parameters (env, run id, as-of date, code location, overrides).
3. Show the run log and every failed check for this run id.

| Activity | Notebook | Folder | Runs after |
|---|---|---|---|
{rows}

`only` limits the run to some activities or tasks (e.g. `c4` or `m2a_02,m3a`); their inputs must already exist.
`generate_bronze` runs only when `input.mode = synthetic`."""
    return notebook([
        md(head),
        md("## 1 · Parameters"),
        code(PARAMS + '\nonly = ""            # "" = every activity; else comma-separated activity names, notebook names or task prefixes',
             ["parameters"]),
        md("## 2 · Load the code"),
        code(BOOTSTRAP),
        md("## 3 · Build and run the DAG"),
        code('''import json

from renewal.config import load_config
from renewal.notebook import resolve_env
from renewal.orchestration import fabric_dag, run_in_process
from renewal.runtime import new_run_id, on_fabric

ENV = resolve_env(env)
_ov = json.loads(overrides_json) if overrides_json else {}
if as_of_date:
    _ov.setdefault("run", {})["as_of_date"] = as_of_date
if workspace:
    _ov.setdefault("storage", {})["workspace"] = workspace
cfg = load_config(env=ENV, config_dir=config_dir or None, overrides=_ov or None)
RUN_ID = run_id or new_run_id(cfg, cfg.run["as_of_date"])
ONLY = [x.strip() for x in only.split(",") if x.strip()] or None
args = {"env": ENV, "config_dir": config_dir, "code_uri": code_uri, "run_id": RUN_ID, "as_of_date": as_of_date,
        "workspace": workspace, "overrides_json": overrides_json}
print("run id:", RUN_ID)

if on_fabric():
    import notebookutils
    dag = fabric_dag(cfg, args, only=ONLY)
    print(json.dumps([(a["name"], a["dependencies"]) for a in dag["activities"]]))
    result = notebookutils.notebook.runMultiple(dag, {"displayDAGViaGraphviz": False})
else:
    result = run_in_process(env=ENV, config_dir=config_dir or None, only=ONLY, run_id=RUN_ID, overrides=_ov or None)
print(result)'''),
        md("## 4 · Run log and failed checks for this run"),
        code('''from pyspark.sql import functions as F

from renewal.lakehouse import Lakehouse
from renewal.runtime import get_spark

lake = Lakehouse(get_spark(cfg), cfg)
log = lake.read("gold.ops_run_log").filter(F.col("run_id") == RUN_ID)
print(log.select("step", "status", "seconds", "checks_passed", "checks_total").orderBy("ended_at").toPandas().to_string(index=False))
failed = lake.read("gold.ops_run_checks").filter((F.col("run_id") == RUN_ID) & (F.col("result") != "PASS"))
print("failed checks:", failed.count())
exit_value = json.dumps({"run_id": RUN_ID, "steps": log.count(), "failed_checks": failed.count()})'''),
        code('''if on_fabric():
    notebookutils.notebook.exit(exit_value)'''),
    ], "nb_99_run_all")


def build() -> dict[str, dict]:
    cfg_dir = os.path.join(ROOT, "config")
    orch = yaml.safe_load(open(os.path.join(cfg_dir, "orchestration.yaml"), encoding="utf-8"))
    tables = yaml.safe_load(open(os.path.join(cfg_dir, "tables.yaml"), encoding="utf-8"))
    specs = yaml.safe_load(open(os.path.join(NB_DIR, "notebook_specs.yaml"), encoding="utf-8"))
    names = {a["name"]: a["path"] for a in orch["activities"]}
    out = {}
    for a in orch["activities"]:
        if a["path"] not in specs:
            raise SystemExit(f"notebooks/notebook_specs.yaml has no entry for {a['path']}")
        deps = [names[d] for d in a["dependencies"]]
        out[os.path.join(a["folder"], f"{a['path']}.ipynb")] = step_notebook(a["path"], specs[a["path"]], a, tables, deps)
    out[os.path.join("99_orchestration", "nb_99_run_all.ipynb")] = orchestrator_notebook(orch["activities"])
    return out


def dumps(nb: dict) -> str:
    return json.dumps(nb, indent=1, ensure_ascii=False) + "\n"


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--check", action="store_true")
    a = ap.parse_args(argv)
    nbs = build()
    stale = []
    for rel, nb in nbs.items():
        path = os.path.join(NB_DIR, rel)
        text = dumps(nb)
        if a.check:
            if not os.path.exists(path) or open(path, encoding="utf-8").read() != text:
                stale.append(rel)
            continue
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(text)
    if a.check:
        if stale:
            print("stale notebooks (run `make notebooks`):", *stale, sep="\n  ")
            return 1
        print(f"{len(nbs)} notebooks up to date")
        return 0
    print(f"wrote {len(nbs)} notebooks under notebooks/")
    return 0


if __name__ == "__main__":
    sys.exit(main())
