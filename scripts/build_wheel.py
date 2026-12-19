#!/usr/bin/env python
"""Build the renewal wheel with the control files bundled inside it (renewal/_bundled_config).

    python scripts/build_wheel.py            # -> dist/renewal-<version>-py3-none-any.whl

Why bundle the config: a Fabric notebook that loads the wheel (code_uri) finds config/ without any extra upload.
To run with edited settings without rebuilding, upload the config folder to OneLake and pass `config_dir`
(see docs/configuration.md).
"""
from __future__ import annotations

import glob
import os
import shutil
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BUNDLE = os.path.join(ROOT, "src", "renewal", "_bundled_config")


def main() -> int:
    shutil.rmtree(BUNDLE, ignore_errors=True)
    shutil.copytree(os.path.join(ROOT, "config"), BUNDLE,
                    ignore=shutil.ignore_patterns("*.template.yaml", "fabric_production*.yaml", "__pycache__"))
    try:
        for old in glob.glob(os.path.join(ROOT, "dist", "renewal-*.whl")):
            os.remove(old)
        subprocess.run([sys.executable, "-m", "build", "--wheel", "--outdir", os.path.join(ROOT, "dist"), ROOT],
                       check=True)
    finally:
        shutil.rmtree(BUNDLE, ignore_errors=True)
        shutil.rmtree(os.path.join(ROOT, "build"), ignore_errors=True)
    wheels = glob.glob(os.path.join(ROOT, "dist", "renewal-*.whl"))
    print("built", *wheels)
    return 0 if wheels else 1


if __name__ == "__main__":
    raise SystemExit(main())
