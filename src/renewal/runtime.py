"""
runtime.py -- what every notebook does first and last.

    rt = start(step="c4_02_subnetwork_hubs", env=env, config_dir=config_dir, run_id=run_id, as_of_date=as_of_date)
    ...                      # the step's work: rt.lake.read(...), rt.lake.write(...), rt.checks
    exit_value = rt.finish(summary)

start()   loads the control files, gets the Spark session (Fabric's own, or a local Spark + Delta session), applies
          Spark settings, opens the lakehouse, fixes the run id and as-of date for every table written.
finish()  appends one row to gold.ops_run_log and the step's checks to gold.ops_run_checks, then raises if a check
          failed (run.fail_on_check_failure) and otherwise returns a JSON exit value for notebookutils.notebook.exit.
"""
from __future__ import annotations

import datetime as dt
import json
import logging
import os
import time
from dataclasses import dataclass, field

import pandas as pd

from renewal.config import Config, load_config
from renewal.lakehouse import Lakehouse
from renewal.utils import Checks

log = logging.getLogger("renewal")


def _utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def on_fabric() -> bool:
    """True inside a Fabric notebook session (notebookutils is importable only there)."""
    try:
        import notebookutils  # noqa: F401
        return True
    except ImportError:
        return False


def get_spark(cfg: Config):
    from pyspark.sql import SparkSession
    if cfg.platform == "fabric":
        spark = SparkSession.builder.getOrCreate()
    else:
        existing = SparkSession.getActiveSession()
        if existing is not None:
            spark = existing
        else:
            from delta import configure_spark_with_delta_pip
            b = (SparkSession.builder.master(cfg.pipeline.get("spark", {}).get("master", "local[4]"))
                 .appName(f"renewal-{cfg.env}")
                 .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                 .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                 .config("spark.driver.memory", os.environ.get("RENEWAL_DRIVER_MEMORY", "4g")))
            for k, v in (cfg.pipeline.get("spark", {}).get("conf") or {}).items():   # static confs need the builder
                b = b.config(k, str(v))
            spark = configure_spark_with_delta_pip(b).getOrCreate()
            spark.sparkContext.setLogLevel("ERROR")
    for k, v in (cfg.pipeline.get("spark", {}).get("conf") or {}).items():
        try:
            spark.conf.set(k, str(v))
        except Exception:  # noqa: BLE001  (some keys are static on Fabric; never fail a run on tuning)
            log.debug("Spark conf %s is static here (set at session start or by the platform)", k)
    return spark


@dataclass
class Runtime:
    cfg: Config
    spark: object
    lake: Lakehouse
    step: str
    task: str
    run_id: str
    as_of_date: str
    started: float = field(default_factory=time.time)
    started_at: dt.datetime = field(default_factory=_utc_now)
    checks: Checks = None
    summary: dict = field(default_factory=dict)

    # ------------------------------------------------------------------ helpers used by the task code
    @property
    def run(self) -> dict:
        return self.cfg.run

    @property
    def data_end(self) -> str:
        return self.cfg.run["data_end"]

    @property
    def min_cell(self) -> int:
        return int(self.cfg.run["min_cell_size"])

    def stamp(self, extra: dict | None = None) -> dict:
        """Columns added to every table written: SOW 3 data controls (as-of date, run id, code-list version)."""
        s = {"as_of_date": self.as_of_date, "run_id": self.run_id,
             "code_list_version": self.cfg.task("m2a")["code_list_version"]}
        s.update(extra or {})
        return s

    def write(self, df, logical: str, mode: str = "overwrite") -> int:
        n = self.lake.write(df, logical, mode=mode, stamp=self.stamp())
        self.summary.setdefault("tables_written", {})[logical] = n
        return n

    def write_pandas(self, pdf: pd.DataFrame, logical: str, mode: str = "overwrite") -> int:
        n = self.lake.write_pandas(pdf, logical, mode=mode, stamp=self.stamp())
        self.summary.setdefault("tables_written", {})[logical] = n
        return n

    def read(self, logical: str):
        return self.lake.read(logical)

    def read_pandas(self, logical: str, columns=None) -> pd.DataFrame:
        return self.lake.read_pandas(logical, columns)

    # ------------------------------------------------------------------ end of the step
    def finish(self, extra_summary: dict | None = None, status: str | None = None) -> str:
        self.summary.update(extra_summary or {})
        ok = self.checks.passed
        status = status or ("SUCCEEDED" if ok else "CHECKS_FAILED")
        ended = _utc_now()
        run_row = pd.DataFrame([{
            "run_id": self.run_id, "step": self.step, "task": self.task, "status": status,
            "started_at": self.started_at.isoformat(), "ended_at": ended.isoformat(),
            "seconds": round(time.time() - self.started, 1), "environment": self.cfg.env,
            "checks_passed": int(sum(r["result"] == "PASS" for r in self.checks.rows)),
            "checks_total": len(self.checks.rows), "summary_json": json.dumps(self.summary, default=str)}])
        self.lake.write_pandas(run_row, "gold.ops_run_log", mode="append", stamp={"as_of_date": self.as_of_date})
        if self.checks.rows:
            chk = self.checks.frame().assign(run_id=self.run_id, checked_at=ended.isoformat())
            self.lake.write_pandas(chk, "gold.ops_run_checks", mode="append", stamp={"as_of_date": self.as_of_date})
        log.info("%s finished: %s (%s/%s checks)", self.step, status, run_row.at[0, "checks_passed"],
                 run_row.at[0, "checks_total"])
        if not ok and self.cfg.run.get("fail_on_check_failure", True):
            raise RuntimeError(f"{self.step}: {len(self.checks.failed)} check(s) failed: {self.checks.failed}")
        return json.dumps({"step": self.step, "status": status, "run_id": self.run_id,
                           "checks": f"{run_row.at[0, 'checks_passed']}/{run_row.at[0, 'checks_total']}"})


def new_run_id(cfg: Config, as_of: str) -> str:
    return f"{cfg.run['run_id_prefix']}_{as_of.replace('-', '')}_{_utc_now():%Y%m%dT%H%M%SZ}"


def start(step: str, env: str = "local", config_dir: str | None = None, run_id: str | None = None,
          as_of_date: str | None = None, workspace: str | None = None, overrides: dict | None = None,
          spark=None) -> Runtime:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    ov = dict(overrides or {})
    if as_of_date:
        ov.setdefault("run", {})["as_of_date"] = as_of_date
    if workspace:
        ov.setdefault("storage", {})["workspace"] = workspace
    cfg = load_config(env=env, config_dir=config_dir, overrides=ov)
    spark = spark or get_spark(cfg)
    as_of = cfg.run["as_of_date"]
    rid = run_id or new_run_id(cfg, as_of)
    task = step.split("_")[0] if not step.startswith("nb_") else "platform"
    rt = Runtime(cfg=cfg, spark=spark, lake=Lakehouse(spark, cfg), step=step, task=task, run_id=rid, as_of_date=as_of)
    rt.checks = Checks(task=task, step=step)
    log.info("step %s | env %s | run %s | as of %s | storage %s", step, env, rid, as_of, cfg.storage["access"])
    return rt
