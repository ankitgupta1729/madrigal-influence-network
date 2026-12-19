"""Execute the generated notebooks with papermill, exactly as a user would: every step notebook in DAG order on a
fresh lakehouse, the orchestrator notebook, and one notebook that loads the code from the built wheel (code_uri)."""
from __future__ import annotations

import glob
import json
import os
import subprocess
import sys

import pytest

pytestmark = pytest.mark.notebooks
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def _run(nb_rel, out, params, cwd=ROOT, env=None):
    import papermill as pm
    return pm.execute_notebook(os.path.join(ROOT, "notebooks", nb_rel), out, parameters=params, kernel_name="python3",
                               cwd=cwd, progress_bar=False, execution_timeout=3600)


@pytest.fixture(scope="module")
def lake_root(tmp_path_factory):
    return str(tmp_path_factory.mktemp("nb_lake"))


def test_every_step_notebook_runs(lake_root, tmp_path):
    from renewal.config import load_config
    from renewal.orchestration import activities, topological
    os.environ["PYTHONPATH"] = os.path.join(ROOT, "src")
    ov = json.dumps({"storage": {"local_root": lake_root}})
    cfg = load_config("local")
    for a in topological(activities(cfg)):
        out = tmp_path / f"{a['path']}.ipynb"
        _run(f"{a['folder']}/{a['path']}.ipynb", str(out), {"env": "local", "run_id": "nb_run", "overrides_json": ov})
        nb = json.load(open(out))
        text = json.dumps(nb["cells"][-2].get("outputs", []))
        assert '"status": "SUCCEEDED"' in text.replace('\\"', '"'), a["path"]


def test_orchestrator_notebook_runs_the_dag(tmp_path):
    os.environ["PYTHONPATH"] = os.path.join(ROOT, "src")
    lake = str(tmp_path / "lake")
    out = tmp_path / "nb_99.ipynb"
    _run("99_orchestration/nb_99_run_all.ipynb", str(out),
         {"env": "local", "run_id": "orch_run", "overrides_json": json.dumps({"storage": {"local_root": lake}})})
    text = json.dumps(json.load(open(out))["cells"])
    assert "failed checks: 0" in text and "c3_02_placement_engine" in text


def test_notebook_loads_code_from_the_wheel(lake_root, tmp_path):
    """code_uri path: no repo on sys.path, cwd outside the repo, config from inside the wheel."""
    subprocess.run([sys.executable, os.path.join(ROOT, "scripts", "build_wheel.py")], check=True, cwd=ROOT,
                   capture_output=True)
    wheel = glob.glob(os.path.join(ROOT, "dist", "renewal-*.whl"))[0]
    os.environ.pop("PYTHONPATH", None)
    out = tmp_path / "c4_01.ipynb"
    _run("c4_partnerships/c4_01_plan_rules.ipynb", str(out),
         {"env": "local", "code_uri": wheel, "run_id": "wheel_run",
          "overrides_json": json.dumps({"storage": {"local_root": lake_root}})}, cwd=str(tmp_path))
    text = json.dumps(json.load(open(out))["cells"])
    assert "renewal_code" in text and "SUCCEEDED" in text
