#!/usr/bin/env python
"""Package the notebooks as Fabric item folders (the format `fab import` and Fabric Git integration read):

    dist/fabric_items/<folder>/<name>.Notebook/.platform
    dist/fabric_items/<folder>/<name>.Notebook/notebook-content.ipynb

logicalId is a UUID5 of the notebook name, so re-building gives the same ids (stable for Git / redeploys).
"""
from __future__ import annotations

import json
import os
import shutil
import sys
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NS = uuid.UUID("6f1c3c3e-8d0a-4c56-9d55-3b8f1a2b7e10")
SCHEMA = "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json"


def items(out: str) -> list[tuple[str, str]]:
    shutil.rmtree(out, ignore_errors=True)
    done = []
    nb_root = os.path.join(ROOT, "notebooks")
    for folder in sorted(os.listdir(nb_root)):
        d = os.path.join(nb_root, folder)
        if not os.path.isdir(d):
            continue
        for f in sorted(os.listdir(d)):
            if not f.endswith(".ipynb"):
                continue
            name = f[:-6]
            item = os.path.join(out, folder, f"{name}.Notebook")
            os.makedirs(item, exist_ok=True)
            shutil.copy(os.path.join(d, f), os.path.join(item, "notebook-content.ipynb"))
            platform = {"$schema": SCHEMA, "metadata": {"type": "Notebook", "displayName": name},
                        "config": {"version": "2.0", "logicalId": str(uuid.uuid5(NS, name))}}
            with open(os.path.join(item, ".platform"), "w", encoding="utf-8") as fh:
                json.dump(platform, fh, indent=2)
            done.append((folder, name))
    return done


def main() -> int:
    out = os.path.join(ROOT, "dist", "fabric_items")
    done = items(out)
    print(f"packaged {len(done)} notebooks into {os.path.relpath(out, ROOT)}")
    return 0 if done else 1


if __name__ == "__main__":
    sys.exit(main())
