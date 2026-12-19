"""
Configuration: one place that reads every control file.

Where the config folder is found (first match wins):
  1. the ``config_dir`` argument (a notebook parameter), e.g. /lakehouse/default/Files/renewal/config
  2. the RENEWAL_CONFIG_DIR environment variable
  3. the repository's ``config/`` folder (editable install / local development)
  4. the copy bundled inside the wheel (``renewal/_bundled_config``), so a Fabric Environment or a wheel copied from
     OneLake works with no extra files

Layout of the folder:
  pipeline.yaml               shared settings (run dates, storage, Spark conf)
  tables.yaml                 every table: layer, physical name, grain, internal flag
  orchestration.yaml          notebook DAG
  environments/<env>.yaml     merged on top of pipeline.yaml (local, fabric, ...)
  tasks/<task>.yaml           thresholds, windows and weights of one task
  reference/<name>.csv        code lists and mappings (stage codes, specialties, test types, ...)
"""
from __future__ import annotations

import copy
import io
import os
import re
from dataclasses import dataclass, field
from importlib import resources
from pathlib import Path
from typing import Any

import pandas as pd
import yaml

TASKS = ("phase1", "m2a", "m3a", "c2", "c4", "c3")


class ConfigError(ValueError):
    """A control file is missing, unreadable or holds an invalid value."""


def _repo_config() -> Path | None:
    here = Path(__file__).resolve()
    for parent in here.parents:
        cand = parent / "config" / "pipeline.yaml"
        if cand.exists():
            return cand.parent
    return None


def resolve_config_dir(config_dir: str | os.PathLike | None = None):
    """Returns a Path or an importlib Traversable pointing at the config folder."""
    if config_dir and "://" in str(config_dir):
        config_dir = _fetch_remote_config(str(config_dir))
    if config_dir:
        p = Path(config_dir)
        if not (p / "pipeline.yaml").exists():
            raise ConfigError(f"config_dir {p} has no pipeline.yaml")
        return p
    env = os.environ.get("RENEWAL_CONFIG_DIR")
    if env:
        return resolve_config_dir(env)
    repo = _repo_config()
    if repo is not None:
        return repo
    bundled = resources.files("renewal").joinpath("_bundled_config")
    if bundled.joinpath("pipeline.yaml").is_file():
        return bundled
    raise ConfigError("No config folder found: pass config_dir, set RENEWAL_CONFIG_DIR, or install the wheel "
                      "built by `make wheel` (it bundles the config).")


def _fetch_remote_config(uri: str) -> str:
    """A OneLake / abfss config folder (e.g. Files/config uploaded by scripts/fabric_deploy.py --upload-config) is
    copied to local disk first (Fabric notebookutils), then read like any folder."""
    local = os.path.join("/tmp", "renewal_config", re.sub(r"[^A-Za-z0-9]+", "_", uri)[-80:])
    try:
        import notebookutils  # type: ignore[import-not-found]
    except ImportError as e:
        raise ConfigError(f"config_dir {uri} is a remote path: only supported inside Fabric") from e
    notebookutils.fs.cp(uri, "file:" + local, True)
    for d, _, files in os.walk(local):      # the copy may land in local/ or in local/<folder name>/
        if "pipeline.yaml" in files:
            return d
    raise ConfigError(f"config_dir {uri} has no pipeline.yaml")


def _read_text(root, *parts: str) -> str:
    node = root
    for p in parts:
        node = node.joinpath(p)
    try:
        return node.read_text(encoding="utf-8")
    except FileNotFoundError as e:
        raise ConfigError(f"missing control file: {'/'.join(parts)}") from e


def _yaml(root, *parts: str) -> dict:
    try:
        data = yaml.safe_load(_read_text(root, *parts))
    except yaml.YAMLError as e:
        raise ConfigError(f"{'/'.join(parts)} is not valid YAML: {e}") from e
    return data or {}


def deep_merge(base: dict, extra: dict) -> dict:
    out = copy.deepcopy(base)
    for k, v in (extra or {}).items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = deep_merge(out[k], v)
        else:
            out[k] = copy.deepcopy(v)
    return out


@dataclass
class Config:
    env: str
    root: Any
    pipeline: dict
    tables: dict
    orchestration: dict
    tasks: dict = field(default_factory=dict)
    _ref_cache: dict = field(default_factory=dict)

    # ------------------------------------------------------------------ convenient views
    @property
    def run(self) -> dict:
        return self.pipeline["run"]

    @property
    def storage(self) -> dict:
        return self.pipeline["storage"]

    @property
    def platform(self) -> str:
        return self.pipeline.get("platform", "local")

    def task(self, name: str) -> dict:
        if name not in self.tasks:
            raise ConfigError(f"unknown task config {name!r}; known: {sorted(self.tasks)}")
        return self.tasks[name]

    def ref(self, name: str) -> pd.DataFrame:
        """A reference CSV (all columns as text)."""
        if name not in self._ref_cache:
            txt = _read_text(self.root, "reference", f"{name}.csv")
            self._ref_cache[name] = pd.read_csv(io.StringIO(txt), dtype=str, keep_default_na=False)
        return self._ref_cache[name].copy()

    # ------------------------------------------------------------------ derived lookups used by several tasks
    def stage_codes(self) -> dict[str, dict[str, list[str]]]:
        """{stage: {code_type: [codes]}} from reference/stage_codes.csv."""
        out: dict = {}
        for r in self.ref("stage_codes").itertuples():
            out.setdefault(r.stage, {}).setdefault(r.code_type, []).append(r.code)
        return out

    def exclusion_codes(self) -> dict[str, list[str]]:
        out: dict = {}
        for r in self.ref("exclusion_codes").itertuples():
            out.setdefault(r.code_type, []).append(r.code)
        return out

    def specialty_group(self) -> dict[str, str]:
        return dict(zip(self.ref("specialties")["specialty"], self.ref("specialties")["group"]))

    def specialties_in(self, group: str) -> list[str]:
        s = self.ref("specialties")
        return s.loc[s["group"] == group, "specialty"].tolist()

    def same_day_rank(self) -> dict[str, int]:
        s = self.ref("specialties")
        return {k: int(v) for k, v in zip(s["specialty"], s["same_day_rank"])}

    def plan_requirements(self) -> dict[str, list[str]]:
        out: dict = {}
        for r in self.ref("plan_requirements").itertuples():
            out.setdefault(r.requirement, []).append(r.allowed_specialty)
        return out

    def test_types(self) -> dict[str, str]:
        t = self.ref("test_types")
        return dict(zip(t["test_type"], t["category"]))

    def abbreviations(self) -> dict[str, str]:
        t = self.ref("abbreviations")
        return dict(zip(t["abbreviation"], t["expansion"]))


def load_config(env: str = "local", config_dir: str | os.PathLike | None = None,
                overrides: dict | None = None) -> Config:
    root = resolve_config_dir(config_dir)
    pipeline = _yaml(root, "pipeline.yaml")
    env_file = _yaml(root, "environments", f"{env}.yaml")
    pipeline = deep_merge(pipeline, env_file)
    pipeline = deep_merge(pipeline, overrides or {})
    tasks = {t: _yaml(root, "tasks", f"{t}.yaml") for t in TASKS}
    # an environment may also override task settings: environments/<env>.yaml -> tasks: {c4: {...}}
    for t, extra in (pipeline.pop("tasks", None) or {}).items():
        tasks[t] = deep_merge(tasks.get(t, {}), extra)
    if pipeline.get("phase1"):
        tasks["phase1"] = deep_merge(tasks["phase1"], pipeline.pop("phase1"))
    cfg = Config(env=env, root=root, pipeline=pipeline, tables=_yaml(root, "tables.yaml"),
                 orchestration=_yaml(root, "orchestration.yaml"), tasks=tasks)
    validate(cfg)
    return cfg


# ---------------------------------------------------------------------------------------------------------- validation
def _need(cond: bool, msg: str):
    if not cond:
        raise ConfigError(msg)


def _iso_date(s, name: str):
    """Dates are compared as text everywhere (and in Spark), so they must be exactly YYYY-MM-DD."""
    import datetime as _dt
    try:
        ok = isinstance(s, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", s) and _dt.date.fromisoformat(s)
    except ValueError:
        ok = False
    if not ok:
        raise ConfigError(f"{name} must be a date written YYYY-MM-DD (quoted in YAML), got {s!r}")


def validate(cfg: Config) -> None:
    """Fails fast, before any data is read, when a control file holds an invalid value."""
    run = cfg.run
    for k in ("as_of_date", "data_end"):
        _need(k in run, f"pipeline.yaml run.{k} is required")
        _iso_date(run[k], f"run.{k}")
    _need(run["data_end"] <= run["as_of_date"], "run.data_end must not be after run.as_of_date")
    _need(int(run.get("min_cell_size", 0)) >= 1, "run.min_cell_size must be >= 1")
    st = cfg.storage
    _need(st.get("access") in ("local", "catalog", "path"), "storage.access must be local, catalog or path")
    _need(set(st.get("lakehouses", {})) >= {"bronze", "silver", "gold"}, "storage.lakehouses needs bronze, silver, gold")
    _need(cfg.pipeline.get("input", {}).get("mode") in ("synthetic", "source"), "input.mode must be synthetic or source")
    if cfg.pipeline["input"]["mode"] == "source":
        _need(bool(cfg.pipeline.get("sources")), "input.mode=source needs a `sources:` mapping in the environment file")
    for layer in ("bronze", "silver", "gold"):
        _need(layer in cfg.tables, f"tables.yaml has no {layer} section")
    # tasks
    m3 = cfg.task("m3a")
    _need(0 < m3["multi_second"] < m3["single_top"] <= 1, "m3a: need 0 < multi_second < single_top <= 1")
    _need(0 < m3["near_tie_gap"] < 1 and int(m3["min_claims"]) >= 1, "m3a: near_tie_gap in (0,1), min_claims >= 1")
    c4 = cfg.task("c4")
    _need(abs(sum(c4["weights"].values()) - 1) < 1e-9, f"c4.weights must add up to 1, got {sum(c4['weights'].values())}")
    _need(0 < c4["alpha"] < 1, "c4.alpha must be between 0 and 1")
    _need(c4["link_rule"] in ("shared", "consecutive"), "c4.link_rule must be shared or consecutive")
    _need(0 <= c4["plan_min_coverage"] <= 1, "c4.plan_min_coverage must be between 0 and 1")
    c3 = cfg.task("c3")
    _need(abs(sum(abs(v) for v in c3["weights"].values()) - 1) < 1e-9, "c3.weights: absolute values must add up to 1")
    _need(c3["weights"]["overlap"] <= 0, "c3.weights.overlap is a penalty and must be <= 0")
    _need(int(c3["n_pick"]) >= 1 and int(c3["max_per_community"]) >= 1, "c3.n_pick and c3.max_per_community >= 1")
    c2 = cfg.task("c2")
    _need(c2["linked_doctors"] in ("ordering", "ordering+hco"), "c2.linked_doctors must be ordering or ordering+hco")
    _need(0 < c2["site_match"]["address_weight"] < 1, "c2.site_match.address_weight must be in (0, 1)")
    m2 = cfg.task("m2a")
    _need(all(d > 0 for d in m2["conversion_windows_days"]), "m2a.conversion_windows_days must be positive")
    for t in ("m3a", "c4"):
        _need(cfg.task(t)["community_method"] in ("leiden", "louvain"), f"{t}.community_method must be leiden/louvain")
    # reference files are readable and consistent
    stages = set(m2["stage_order"])
    coded = set(cfg.ref("stage_codes")["stage"])
    _need(coded <= stages, "reference/stage_codes.csv has a stage not in m2a.stage_order")
    _need(stages <= coded, f"m2a.stage_order has stage(s) with no codes: {sorted(stages - coded)}")
    _need(c3["demand_stage"] in coded, "c3.demand_stage must be a stage in reference/stage_codes.csv")
    _need(set(m2["stage_names"]) == stages, "m2a.stage_names must name every stage in stage_order")
    reqs = set(cfg.plan_requirements())
    _need(len(reqs) > 0, "reference/plan_requirements.csv is empty")
    # orchestration DAG references existing activities
    names = {a["name"] for a in cfg.orchestration["activities"]}
    for a in cfg.orchestration["activities"]:
        _need(set(a.get("dependencies", [])) <= names, f"orchestration: {a['name']} depends on an unknown activity")
    done: set = set()
    pending = list(cfg.orchestration["activities"])
    while pending:                                    # the DAG must have no cycle
        ready = [a for a in pending if set(a.get("dependencies", [])) <= done]
        _need(bool(ready), f"orchestration: cycle among {[a['name'] for a in pending]}")
        for a in ready:
            done.add(a["name"])
            pending.remove(a)
