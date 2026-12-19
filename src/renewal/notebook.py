"""
notebook.py -- the few helpers every notebook calls, so the notebooks stay thin and identical in shape:

    rt = start_step("c4_02_subnetwork_hubs", env, config_dir, run_id, as_of_date, workspace, overrides_json)
    run_step(rt)                 # the step function from renewal.steps
    show_checks(rt)              # the recorded checks as a table
    preview(rt, "gold.c4_partner_hubs")
    exit_value = finish_step(rt) # writes the run log; raises if a check failed (fail_on_check_failure)

On Fabric the notebook then calls notebookutils.notebook.exit(exit_value) at top level (never inside try/except, which
would swallow the exit), so the orchestrator receives the JSON exit value.
"""
from __future__ import annotations

import json

from renewal.runtime import Runtime, on_fabric, start
from renewal.steps import STEPS


def resolve_env(env: str | None) -> str:
    """'' or None -> 'fabric' inside a Fabric notebook, 'local' anywhere else."""
    return env or ("fabric" if on_fabric() else "local")


def start_step(step: str, env: str = "", config_dir: str = "", run_id: str = "", as_of_date: str = "",
               workspace: str = "", overrides_json: str = "") -> Runtime:
    if step not in STEPS:
        raise KeyError(f"unknown step {step!r}; known: {sorted(STEPS)}")
    overrides = json.loads(overrides_json) if overrides_json else None
    return start(step, env=resolve_env(env), config_dir=config_dir or None, run_id=run_id or None,
                 as_of_date=as_of_date or None, workspace=workspace or None, overrides=overrides)


def run_step(rt: Runtime):
    return STEPS[rt.step](rt)


def _display(df, n: int):
    if on_fabric():
        try:
            display(df.limit(n))  # noqa: F821  (Fabric notebook built-in)
            return
        except NameError:
            pass
    print(df.limit(n).toPandas().to_string(max_colwidth=60))


def show_checks(rt: Runtime):
    """Prints the step's checks (PASS / FAIL with detail) and returns them as a pandas frame."""
    t = rt.checks.frame()
    if len(t):
        print(t[["check", "result", "detail"]].to_string(index=False, max_colwidth=90))
    else:
        print("(this step records no checks)")
    return t


def preview(rt: Runtime, logical: str, n: int = 20):
    """Shows the first rows of an output table (internal patient-level tables are never shown)."""
    layer, key = logical.split(".", 1)
    if rt.cfg.tables[layer][key].get("internal"):
        print(f"{logical} is internal (patient-level): not previewed")
        return
    if not rt.lake.exists(logical):
        print(f"{logical} does not exist yet")
        return
    _display(rt.read(logical), n)


def finish_step(rt: Runtime) -> str:
    return rt.finish()
