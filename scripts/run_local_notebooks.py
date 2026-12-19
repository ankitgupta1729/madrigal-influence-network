#!/usr/bin/env python
"""Execute the real notebooks locally with papermill (local Spark + Delta in .lakehouse/), in DAG order.

    python scripts/run_local_notebooks.py                     # every notebook
    python scripts/run_local_notebooks.py --only c4           # only the C4 notebooks (inputs must exist)
    python scripts/run_local_notebooks.py --orchestrator      # run notebooks/99_orchestration/nb_99_run_all instead

Executed copies (with outputs) are written to .runs/<run_id>/; the source notebooks are never modified.
The kernel is a plain Python 3 kernel (Fabric's synapse_pyspark kernel exists only in Fabric).
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))

from renewal.config import load_config  # noqa: E402
from renewal.orchestration import activities, topological  # noqa: E402
from renewal.runtime import new_run_id  # noqa: E402


def main(argv=None) -> int:
    import papermill as pm
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--env", default="local")
    ap.add_argument("--only", nargs="*", default=None)
    ap.add_argument("--kernel", default="python3")
    ap.add_argument("--orchestrator", action="store_true")
    ap.add_argument("--overrides-json", default="")
    ap.add_argument("--timeout", type=int, default=3600, help="seconds per cell")
    a = ap.parse_args(argv)
    cfg = load_config(env=a.env)
    run_id = new_run_id(cfg, cfg.run["as_of_date"])
    out_dir = os.path.join(ROOT, ".runs", run_id)
    os.makedirs(out_dir, exist_ok=True)
    params = {"env": a.env, "run_id": run_id, "overrides_json": a.overrides_json}
    env = dict(os.environ, PYTHONPATH=os.pathsep.join([os.path.join(ROOT, "src"), os.environ.get("PYTHONPATH", "")]))
    os.environ.update(env)
    if a.orchestrator:
        todo = [("nb_99_run_all", os.path.join(ROOT, "notebooks", "99_orchestration", "nb_99_run_all.ipynb"))]
        params["only"] = ",".join(a.only or [])
    else:
        todo = [(x["path"], os.path.join(ROOT, "notebooks", x["folder"], f"{x['path']}.ipynb"))
                for x in topological(activities(cfg, a.only))]
    results = []
    for name, path in todo:
        t0 = time.time()
        pm.execute_notebook(path, os.path.join(out_dir, os.path.basename(path)), parameters=params,
                            kernel_name=a.kernel, cwd=ROOT, execution_timeout=a.timeout, progress_bar=False,
                            log_output=False)
        results.append({"notebook": name, "seconds": round(time.time() - t0, 1)})
        print(f"OK  {name:<34} {results[-1]['seconds']:>6.1f}s", flush=True)
    print(json.dumps({"run_id": run_id, "notebooks": len(results), "executed_copies": os.path.relpath(out_dir, ROOT)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
