"""Spark + Delta integration: the whole DAG on a fresh local lakehouse, compared with tests/expected/; plus the
worked examples of the business-rule docs run through the real Spark steps."""
from __future__ import annotations

import os

import numpy as np
import pandas as pd
import pytest

pytestmark = pytest.mark.spark
HERE = os.path.dirname(os.path.abspath(__file__))
EXPECTED = os.path.join(os.path.dirname(HERE), "expected")
STAMP = {"as_of_date", "run_id", "code_list_version"}


@pytest.fixture(scope="module")
def full_run(spark, tmp_path_factory):
    from renewal.config import load_config
    from renewal.lakehouse import Lakehouse
    from renewal.orchestration import run_in_process
    root = str(tmp_path_factory.mktemp("lake"))
    ov = {"storage": {"local_root": root}}
    results = run_in_process(env="local", run_id="it_run", overrides=ov, spark=spark)
    cfg = load_config("local", overrides=ov)
    return results, cfg, Lakehouse(spark, cfg)


def test_every_step_succeeded(full_run):
    results, cfg, lake = full_run
    assert len(results) == 21
    log = lake.read_pandas("gold.ops_run_log")
    log = log[log["run_id"] == "it_run"]
    assert len(log) == 21 and (log["status"] == "SUCCEEDED").all()


def test_every_check_passed(full_run):
    _, _, lake = full_run
    chk = lake.read_pandas("gold.ops_run_checks")
    chk = chk[chk["run_id"] == "it_run"]
    assert len(chk) > 80
    assert (chk["result"] == "PASS").all(), chk[chk["result"] != "PASS"][["step", "check", "detail"]].to_string()


def _norm(df: pd.DataFrame) -> pd.DataFrame:
    df = df.drop(columns=[c for c in STAMP if c in df.columns]).astype(str)
    df = df.replace({"nan": "", "None": "", "NaN": "", "<NA>": "", "True": "true", "False": "false"})
    return df.sort_values(list(df.columns)).reset_index(drop=True)


def _same(a: pd.Series, b: pd.Series) -> bool:
    x, y = pd.to_numeric(a, errors="coerce"), pd.to_numeric(b, errors="coerce")
    if x.notna().equals(y.notna()) and x.notna().any():
        num = x.notna()
        return bool(np.allclose(x[num], y[num], rtol=1e-6, atol=1e-9) and (a[~num] == b[~num]).all())
    return bool((a == b).all())


@pytest.mark.parametrize("table", sorted(f[:-4] for f in os.listdir(EXPECTED) if f.endswith(".csv")))
def test_gold_matches_expected(full_run, table):
    _, _, lake = full_run
    exp = pd.read_csv(os.path.join(EXPECTED, f"{table}.csv"), dtype=str, keep_default_na=False)
    got = lake.read_pandas(f"gold.{table}")
    assert sorted(set(got.columns) - STAMP) == sorted(set(exp.columns) - STAMP), table
    assert len(got) == len(exp), (table, len(got), len(exp))
    e, g = _norm(exp), _norm(got[exp.columns])
    for c in e.columns:
        e, g = e.sort_values(list(e.columns)).reset_index(drop=True), g.sort_values(list(g.columns)).reset_index(drop=True)
        assert _same(e[c], g[c]), (table, c)


def test_no_patient_columns_in_published_tables(full_run):
    from renewal.utils import PATIENT_COLUMNS
    _, cfg, lake = full_run
    for layer in ("silver", "gold"):
        for key, meta in cfg.tables[layer].items():
            if meta.get("internal") or not lake.exists(f"{layer}.{key}"):
                continue
            cols = set(lake.read(f"{layer}.{key}").columns)
            assert not (cols & PATIENT_COLUMNS), (layer, key)


def test_every_output_is_stamped(full_run):
    _, cfg, lake = full_run
    for key in cfg.tables["gold"]:
        if key.startswith("ops_"):
            continue
        df = lake.read(f"gold.{key}")
        assert STAMP <= set(df.columns), key
        assert df.select("run_id").distinct().toPandas()["run_id"].tolist() in ([], ["it_run"]), key


def test_reconciliations_add_up(full_run):
    _, _, lake = full_run
    m2 = lake.read_pandas("gold.m2a_reconciliation").set_index("step")["rows"]
    dropped = m2[m2.index.str.startswith("dropped")].sum()
    assert m2["claims read"] == m2["claims kept"] + dropped
    c4 = lake.read_pandas("gold.c4_visit_reconciliation")
    read = c4.loc[c4["step"] == "visits read", "rows"].iloc[0]
    kept = c4.loc[c4["step"] == "visits kept", "rows"].iloc[0]
    assert read == kept + c4["rows_dropped"].sum()


def test_suppression_in_display_columns(full_run):
    from renewal.utils import suppress
    _, cfg, lake = full_run
    k = cfg.run["min_cell_size"]
    f = lake.read_pandas("gold.m2a_funnel_hcp_month")
    for s in ("tested", "diagnosed", "treated", "rezdiffra"):
        assert (f[f"{s}_display"] == f[s].map(lambda n: suppress(n, k))).all()


def test_rerunning_a_step_is_idempotent(full_run, spark):
    from renewal.runtime import start
    from renewal.steps import STEPS
    _, cfg, lake = full_run
    before = lake.read_pandas("gold.c4_partner_hubs")
    rt = start("c4_02_subnetwork_hubs", env="local", run_id="it_run",
               overrides={"storage": {"local_root": cfg.storage["local_root"]}}, spark=spark)
    STEPS[rt.step](rt)
    rt.finish()
    after = lake.read_pandas("gold.c4_partner_hubs")
    assert len(after) == len(before)
    pd.testing.assert_frame_equal(before.sort_values("hcp_npi").reset_index(drop=True),
                                  after.sort_values("hcp_npi").reset_index(drop=True))


def test_lakehouse_refuses_patient_columns_in_published_tables(full_run):
    _, _, lake = full_run
    with pytest.raises(ValueError, match="patient-level"):
        lake.write_pandas(pd.DataFrame({"patient_id": ["p1"], "x": [1]}), "gold.c3_bench")
    with pytest.raises(Exception, match="not declared"):
        lake.ref("gold.not_a_table")


# ------------------------------------------------------------------ business-rule worked examples on real Spark steps
def _npi(i):
    from renewal.utils import make_npi
    return make_npi(i)


def test_br01_worked_example(make_rt):
    """docs/business-rules/BR-01-patient-stages.md: P1's journey, same-day rank, exclusion, under-age."""
    from renewal.m2a.pipeline import episodes
    rt = make_rt("m2a_02_episodes_funnel")
    a, b = _npi(1), _npi(2)
    rows = [("c1", "P1", a, "2026-01-10", "LAB", "FIB4"), ("c2", "P1", b, "2026-01-10", "PX", "91200"),
            ("c3", "P1", b, "2026-02-02", "DX", "K75.81"), ("c4", "P1", b, "2026-03-15", "RX", "REZDIFFRA"),
            ("c5", "P2", b, "2026-01-05", "DX", "K70.30"), ("c6", "P2", b, "2026-01-06", "DX", "K75.81"),
            ("c7", "P3", a, "2026-01-07", "LAB", "FIB4")]
    cl = pd.DataFrame(rows, columns=["claim_id", "patient_id", "hcp_npi", "event_date", "code_type", "code"])
    cl["event_date"] = pd.to_datetime(cl["event_date"]).dt.date
    cl = cl.assign(facility_id="H1", payer_plan="p", npi_valid=True)
    rt.write_pandas(cl, "silver.claims")
    rt.write_pandas(pd.DataFrame({"hcp_npi": [a, b], "madrigal_specialty": ["PCP_IM", "HEP"]}), "silver.hcps")
    rt.write_pandas(pd.DataFrame({"patient_id": ["P1", "P2", "P3"], "birth_year": [1970, 1970, 2012]}), "silver.patients")
    s = episodes(rt)
    ep = rt.read_pandas("silver.m2a_episodes").set_index("patient_id")
    assert list(ep.index) == ["P1"] and s["excluded_by_code"] == 1 and s["excluded_under_age"] == 1
    r = ep.loc["P1"]
    assert (str(r["T_date"]), r["T_npi"], str(r["D_date"]), r["D_npi"]) == ("2026-01-10", a, "2026-02-02", b)
    assert str(r["Tx_date"]) == str(r["R_date"]) == "2026-03-15" and r["furthest_stage"] == "R"
    assert rt.checks.passed, rt.checks.frame()


def test_br03_link_rules(spark):
    """docs/business-rules/BR-03-claims-source.md example: shared vs consecutive."""
    from renewal.c4.pipeline import build_links
    v = spark.createDataFrame(pd.DataFrame({
        "patient_id": ["P5"] * 3, "hcp_npi": ["E1", "G1", "G2"], "claim_id": ["1", "2", "3"], "payer_plan": "x",
        "event_date": pd.to_datetime(["2026-02-03", "2026-02-20", "2026-02-20"]).date}))
    p = {"max_hcp_per_patient": 100, "link_rule": "shared"}
    shared = build_links(v, p).toPandas().set_index(["hcp_a", "hcp_b"])
    assert set(shared.index) == {("E1", "G1"), ("E1", "G2"), ("G1", "G2")}
    assert shared.loc[("E1", "G1"), "a_first"] == 1 and shared.loc[("G1", "G2"), "same_day"] == 1
    cons = build_links(v, {**p, "link_rule": "consecutive"}).toPandas()
    assert list(zip(cons["hcp_a"], cons["hcp_b"])) == [("E1", "G1")]


def test_m3a_handoff_guide_example(spark):
    from renewal.m3a.pipeline import handoff_steps
    d = {n: _npi(300 + i) for i, n in enumerate(["Patel", "Rao", "Singh", "Brown", "Lee", "Gomez", "Khan"])}
    hmap = spark.createDataFrame(pd.DataFrame({"hcp_npi": list(d.values()),
                                               "primary_hco": ["H4", "H1", "H5", "H6", "", "H3", "H2"],
                                               "category": ["single"] * 4 + ["unaffiliated", "single", "multi"]}))
    rows = [("P01", "T", "2026-01-03", "Patel"), ("P01", "D", "2026-01-20", "Rao"), ("P01", "Tx", "2026-02-10", "Rao"),
            ("P01", "R", "2026-03-15", "Singh"), ("P02", "T", "2026-01-05", "Brown"),
            ("P02", "D", "2026-02-02", "Singh"), ("P02", "Tx", "2026-03-01", "Singh"),
            ("P03", "T", "2026-01-10", "Lee"), ("P03", "D", "2026-01-15", "Rao"),
            ("P04", "T", "2026-01-02", "Patel"), ("P04", "D", "2026-09-25", "Gomez"),
            ("P05", "D", "2026-01-12", "Khan"), ("P05", "Tx", "2026-01-12", "Rao")]
    st = spark.createDataFrame(pd.DataFrame([dict(patient_id=p, stage=s, stage_date=pd.Timestamp(t).date(), hcp_npi=d[n])
                                             for p, s, t, n in rows]))
    s = handoff_steps(st, hmap, 180).toPandas().sort_values(["patient_id", "stage_date", "stage_pair"])
    got = [(r.patient_id, r.from_hco, r.to_hco, r.stage_pair, int(r.gap_days), r.kind) for r in s.itertuples()]
    assert got == [("P01", "H4", "H1", "T→D", 17, "handoff"), ("P01", "H1", "H1", "D→Tx", 21, "stay"),
                   ("P01", "H1", "H5", "Tx→R", 33, "handoff"), ("P02", "H6", "H5", "T→D", 28, "handoff"),
                   ("P02", "H5", "H5", "D→Tx", 27, "stay"), ("P03", "UNKNOWN", "H1", "T→D", 5, "unknown"),
                   ("P04", "H4", "H3", "T→D", 266, "dropped_window"), ("P05", "H2", "H1", "D→Tx", 0, "handoff")]
    assert bool(s[s["patient_id"] == "P05"]["from_multi"].iloc[0])


def test_m3a_graph_guide_example(cfg):
    from renewal.m3a.pipeline import hco_graph_scores
    H = ["H1", "H2", "H3", "H4", "H5", "H6"]
    M = [[12, 5, 0, 0, 2, 0], [2, 8, 0, 0, 1, 0], [1, 0, 10, 0, 5, 0], [6, 2, 0, 3, 0, 0], [0, 0, 3, 0, 9, 0],
         [0, 0, 3, 0, 6, 4]]
    s, q, _ = hco_graph_scores(pd.DataFrame(M, index=H, columns=H), cfg.task("m3a"))
    s = s.set_index("hco_id")
    assert [round(s.loc[h, "pagerank"], 3) for h in H] == [0.158, 0.126, 0.323, 0.025, 0.342, 0.025]
    assert [s.loc[h, "betweenness"] for h in H] == [7, 0, 4, 0, 3, 0]
    assert round(q, 3) == 0.387 and s.loc["H5", "in_strength"] == 14
    assert [round(s.loc[h, "retention"] * 100) for h in H] == [63, 73, 62, 27, 75, 31]
    assert s.loc["H1", "community"] == s.loc["H2", "community"] == s.loc["H4", "community"] != s.loc["H5", "community"]
