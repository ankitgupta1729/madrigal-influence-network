"""Project-level consistency: notebooks, specs, tables, DAG, docs, synthetic data, no secrets or internal names."""
import json
import os
import re
import subprocess
import sys

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "scripts"))


def _yaml(*p):
    return yaml.safe_load(open(os.path.join(ROOT, *p), encoding="utf-8"))


def test_notebooks_are_up_to_date():
    r = subprocess.run([sys.executable, os.path.join(ROOT, "scripts", "generate_notebooks.py"), "--check"],
                       capture_output=True, text=True)
    assert r.returncode == 0, r.stdout + r.stderr


def test_every_step_has_a_notebook_spec_and_function():
    from renewal.steps import STEPS
    orch, specs = _yaml("config", "orchestration.yaml"), _yaml("notebooks", "notebook_specs.yaml")
    paths = [a["path"] for a in orch["activities"]]
    assert set(paths) == set(STEPS) == set(specs)
    for a in orch["activities"]:
        assert os.path.exists(os.path.join(ROOT, "notebooks", a["folder"], f"{a['path']}.ipynb"))


def test_spec_tables_are_declared():
    tables, specs = _yaml("config", "tables.yaml"), _yaml("notebooks", "notebook_specs.yaml")
    for name, s in specs.items():
        for t in s["reads"] + s["writes"] + [s["preview"]]:
            layer, key = t.split(".", 1)
            assert key in tables[layer], (name, t)


def test_rule_and_method_links_resolve():
    import generate_notebooks as g
    for rel in g.RULE_DOCS.values():
        assert os.path.exists(os.path.join(ROOT, "docs", "business-rules", rel)), rel
    for target in g.METHOD_DOCS.values():
        f, _, anchor = target.partition("#")
        text = open(os.path.join(ROOT, "docs", "methods", f), encoding="utf-8").read()
        slugs = {re.sub(r"[^\w\- ]", "", h.lower()).strip().replace(" ", "-")
                 for h in re.findall(r"^#+ (.+)$", text, flags=re.M)}
        assert anchor in slugs, (target, sorted(slugs))


def test_markdown_relative_links_resolve():
    bad = []
    for d, _, files in os.walk(ROOT):
        if any(x in d for x in (".git", ".lakehouse", ".runs", "node_modules", ".venv")):
            continue
        for f in files:
            if not f.endswith(".md"):
                continue
            text = open(os.path.join(d, f), encoding="utf-8").read()
            for link in re.findall(r"\]\(([^)#\s]+)(?:#[^)]*)?\)", text):
                if link.startswith(("http", "mailto:")):
                    continue
                if not os.path.exists(os.path.normpath(os.path.join(d, link))):
                    bad.append((os.path.relpath(os.path.join(d, f), ROOT), link))
    assert not bad, bad


def test_notebook_structure():
    nb = json.load(open(os.path.join(ROOT, "notebooks", "c4_partnerships", "c4_02_subnetwork_hubs.ipynb")))
    tagged = [c for c in nb["cells"] if "parameters" in c["metadata"].get("tags", [])]
    assert len(tagged) == 1 and nb["metadata"]["kernelspec"]["name"] == "synapse_pyspark"
    src = "".join("".join(c["source"]) for c in nb["cells"])
    assert "notebookutils.notebook.exit(exit_value)" in src and 'STEP = "c4_02_subnetwork_hubs"' in src
    exit_cell = [c for c in nb["cells"] if "notebook.exit" in "".join(c["source"])][0]
    assert "try:" not in "".join(exit_cell["source"])        # exit must not be swallowed by try/except


def test_fabric_dag(cfg):
    from renewal.orchestration import activities, fabric_dag, topological
    dag = fabric_dag(cfg, {"env": "fabric", "run_id": "r1"})
    names = [a["name"] for a in dag["activities"]]
    assert len(names) == 21 and names[0] == "generate_bronze" and dag["concurrency"] == 4
    seen = set()
    for a in dag["activities"]:
        assert set(a["dependencies"]) <= seen and a["args"]["run_id"] == "r1"
        seen.add(a["name"])
    only = [a["name"] for a in topological(activities(cfg, ["c4"]))]
    assert only == ["c4_01", "c4_02", "c4_03", "c4_04"]


def test_source_mode_skips_the_generator(cfg):
    import copy

    from renewal.orchestration import activities
    c = copy.deepcopy(cfg)
    c.pipeline["input"]["mode"] = "source"
    names = [a["name"] for a in activities(c)]
    assert "generate_bronze" not in names and "bronze_to_silver" in names
    assert next(a for a in activities(c) if a["name"] == "bronze_to_silver")["dependencies"] == []


def test_synthetic_csvs_match_the_generator(tmp_path):
    from renewal.synthetic.world import build, write
    tables, key = build(_yaml("config", "pipeline.yaml")["input"]["synthetic_seed"])
    write(tables, key, str(tmp_path))
    for f in os.listdir(tmp_path):
        assert open(tmp_path / f, encoding="utf-8").read() == open(os.path.join(ROOT, "data", "synthetic", f),
                                                                    encoding="utf-8").read(), f


def test_no_secrets_or_internal_names_committed():
    pattern = re.compile(r"(mdgl-|nitro|lh_comm_|comm_nitro|client_secret\s*=\s*['\"][^<'\"]{8,}|AccountKey=)", re.I)
    hits = []
    for d, dirs, files in os.walk(ROOT):
        dirs[:] = [x for x in dirs if x not in (".git", ".lakehouse", ".runs", ".venv", "dist", "build", "__pycache__")]
        for f in files:
            if f.endswith((".py", ".md", ".yaml", ".yml", ".csv", ".ipynb", ".toml", ".json", ".example")):
                text = open(os.path.join(d, f), encoding="utf-8", errors="ignore").read()
                if pattern.search(text) and f != "test_project.py":
                    hits.append(os.path.relpath(os.path.join(d, f), ROOT))
    assert not hits, hits
    assert not os.path.exists(os.path.join(ROOT, ".env")) or ".env" in open(os.path.join(ROOT, ".gitignore")).read()
