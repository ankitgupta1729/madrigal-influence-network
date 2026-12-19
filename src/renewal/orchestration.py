"""
orchestration.py -- the notebook DAG (config/orchestration.yaml) in three forms:

  fabric_dag()      the dict notebookutils.notebook.runMultiple() expects on Fabric (used by nb_99_run_all)
  topological()     a valid sequential order (local runs, CI, papermill)
  run_in_process()  runs every step function in one Python process against one Spark session (fast local / CI run)
"""
from __future__ import annotations

import logging
import time

from renewal.config import Config, load_config

log = logging.getLogger(__name__)


def activities(cfg: Config, only: list[str] | None = None) -> list[dict]:
    """The DAG's activities, skipping the ones whose only_if_input_mode does not match, and (optionally) keeping only
    the named activities / task prefixes (e.g. ["c4"] or ["m2a_02"]) plus nothing else -- callers must make sure the
    upstream tables already exist."""
    mode = cfg.pipeline["input"]["mode"]
    acts = [a for a in cfg.orchestration["activities"]
            if a.get("only_if_input_mode") in (None, mode)]
    keep = {a["name"] for a in acts}
    out = []
    for a in acts:
        if only and not any(a["name"] == o or a["name"].startswith(f"{o}_") or a["path"] == o for o in only):
            continue
        out.append({**a, "dependencies": [d for d in a["dependencies"] if d in keep]})
    if only:
        names = {a["name"] for a in out}
        for a in out:
            a["dependencies"] = [d for d in a["dependencies"] if d in names]
    return out


def topological(acts: list[dict]) -> list[dict]:
    """Kahn's algorithm; keeps the file order among activities that are ready at the same time."""
    done, order, pending = set(), [], list(acts)
    while pending:
        ready = [a for a in pending if set(a["dependencies"]) <= done]
        if not ready:
            raise ValueError(f"orchestration.yaml: cycle or unknown dependency among {[a['name'] for a in pending]}")
        a = ready[0]
        order.append(a)
        done.add(a["name"])
        pending.remove(a)
    return order


def fabric_dag(cfg: Config, args: dict, only: list[str] | None = None, workspace_id: str | None = None) -> dict:
    """notebookutils.notebook.runMultiple DAG. Every child notebook receives the same `args` (env, run_id, ...)."""
    o = cfg.orchestration
    acts = []
    for a in topological(activities(cfg, only)):
        act = {"name": a["name"], "path": a["path"], "timeoutPerCellInSeconds": int(o["timeout_per_cell_seconds"]),
               "args": dict(args), "dependencies": list(a["dependencies"]),
               "retry": int(o.get("retry", 0)), "retryIntervalInSeconds": int(o.get("retry_interval_seconds", 30))}
        if workspace_id:
            act["workspace"] = workspace_id
        acts.append(act)
    return {"activities": acts, "timeoutInSeconds": int(o["dag_timeout_seconds"]), "concurrency": int(o["concurrency"])}


def run_in_process(env: str = "local", config_dir: str | None = None, only: list[str] | None = None,
                   run_id: str | None = None, overrides: dict | None = None, spark=None) -> list[dict]:
    """Runs the DAG step by step in this process (same code the notebooks call). Stops at the first failure."""
    from renewal.runtime import get_spark, new_run_id, start
    from renewal.steps import STEPS

    cfg = load_config(env=env, config_dir=config_dir, overrides=overrides)
    spark = spark or get_spark(cfg)
    rid = run_id or new_run_id(cfg, cfg.run["as_of_date"])
    results = []
    for a in topological(activities(cfg, only)):
        t0 = time.time()
        rt = start(a["path"], env=env, config_dir=config_dir, run_id=rid, overrides=overrides, spark=spark)
        STEPS[a["path"]](rt)
        exit_value = rt.finish()
        results.append({"activity": a["name"], "notebook": a["path"], "seconds": round(time.time() - t0, 1),
                        "exit": exit_value})
        log.info("done %s in %.1fs", a["path"], time.time() - t0)
    return results
