"""Shared fixtures. Unit tests need no Spark; tests marked `spark` / `notebooks` start a local Spark + Delta session."""
from __future__ import annotations

import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC = os.path.join(ROOT, "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)


@pytest.fixture(scope="session")
def cfg():
    from renewal.config import load_config
    return load_config("local")


@pytest.fixture(scope="session")
def spark():
    from renewal.config import load_config
    from renewal.runtime import get_spark
    return get_spark(load_config("local"))


@pytest.fixture()
def make_rt(spark, tmp_path):
    """A Runtime on an empty local lakehouse in tmp_path (for small hand-made inputs)."""
    from renewal.runtime import start

    def _make(step: str = "m2a_02_episodes_funnel", overrides: dict | None = None):
        ov = {"storage": {"local_root": str(tmp_path / "lake")}}
        for k, v in (overrides or {}).items():
            ov.setdefault(k, {}).update(v) if isinstance(v, dict) else ov.__setitem__(k, v)
        return start(step, env="local", run_id="test_run", overrides=ov, spark=spark)
    return _make
