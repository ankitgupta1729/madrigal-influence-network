#!/usr/bin/env python
"""Run the whole notebook DAG (or part of it) in one Python process against local Delta tables or Fabric.

    python scripts/run_pipeline.py                       # everything, env local (.lakehouse/)
    python scripts/run_pipeline.py --only c4             # only the C4 steps (upstream tables must exist)
    python scripts/run_pipeline.py --only m2a_02 m3a     # one step plus a whole task
    python scripts/run_pipeline.py --as-of-date 2026-11-30 --set run.min_cell_size=11

The notebooks call exactly the same step functions; scripts/run_local_notebooks.py runs the real notebooks instead.
"""
from __future__ import annotations

import argparse
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src"))

from renewal.orchestration import run_in_process  # noqa: E402


def parse_set(items: list[str]) -> dict:
    """--set a.b.c=value  ->  {"a": {"b": {"c": value}}} (value parsed as YAML: numbers, true/false, lists)."""
    import yaml
    out: dict = {}
    for it in items or []:
        key, _, raw = it.partition("=")
        cur = out
        parts = key.split(".")
        for p in parts[:-1]:
            cur = cur.setdefault(p, {})
        cur[parts[-1]] = yaml.safe_load(raw)
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--env", default=os.environ.get("RENEWAL_ENV", "local"))
    ap.add_argument("--config-dir", default=None)
    ap.add_argument("--only", nargs="*", default=None, help="activity names, notebook names or task prefixes")
    ap.add_argument("--run-id", default=None)
    ap.add_argument("--as-of-date", default=None)
    ap.add_argument("--set", nargs="*", default=[], help="config overrides, e.g. tasks.c4.alpha=0.01")
    a = ap.parse_args(argv)
    ov = parse_set(a.set)
    if a.as_of_date:
        ov.setdefault("run", {})["as_of_date"] = a.as_of_date
    res = run_in_process(env=a.env, config_dir=a.config_dir, only=a.only, run_id=a.run_id, overrides=ov or None)
    for r in res:
        print(f"{r['notebook']:<34} {r['seconds']:>7.1f}s  {r['exit']}")
    print(json.dumps({"steps": len(res), "status": "SUCCEEDED"}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
