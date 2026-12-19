"""NPI check, suppression, config loading and validation, patient-column guard."""
import copy

import pytest

from renewal import config as C
from renewal.utils import Checks, is_valid_npi, make_npi, suppress


@pytest.mark.parametrize("npi,ok", [("1000000012", True), ("1000000013", False), ("BS0584284", False),
                                    ("4000014748", False), ("100000001", False), ("", False), (None, False)])
def test_luhn(npi, ok):
    assert is_valid_npi(npi) is ok


def test_make_npi_always_valid():
    assert all(is_valid_npi(make_npi(i)) for i in range(10000, 10500))


def test_suppress_doc_example():
    assert [suppress(n, 11) for n in (0, 1, 3, 10, 11, 250)] == ["0", "<11", "<11", "<11", "11", "250"]


def test_checks_hard_and_soft():
    c = Checks(task="x", step="x_01")
    c.add("ok", True)
    c.add("soft fail", False, "detail")
    assert not c.passed and c.failed == ["soft fail"]
    assert list(c.frame()["result"]) == ["PASS", "FAIL"]


def test_both_environments_load_and_validate():
    for env in ("local", "fabric"):
        cfg = C.load_config(env)
        assert set(cfg.storage["lakehouses"]) == {"bronze", "silver", "gold"}
        assert abs(sum(cfg.task("c4")["weights"].values()) - 1) < 1e-9


def test_overrides_merge_deeply():
    cfg = C.load_config("local", overrides={"tasks": {"c4": {"alpha": 0.01}}, "run": {"min_cell_size": 20}})
    assert cfg.task("c4")["alpha"] == 0.01 and cfg.task("c4")["top_k"] == 3 and cfg.run["min_cell_size"] == 20


@pytest.mark.parametrize("override,msg", [
    ({"tasks": {"c4": {"weights": {"adamic_adar": 0.9, "jaccard": 0.15, "same_hco": 0.2, "same_community": 0.15,
                                   "distance": 0.15}}}}, "c4.weights"),
    ({"tasks": {"c4": {"alpha": 1.5}}}, "alpha"),
    ({"tasks": {"c4": {"link_rule": "referral"}}}, "link_rule"),
    ({"tasks": {"m3a": {"multi_second": 0.7}}}, "multi_second"),
    ({"tasks": {"c3": {"weights": {"demand": 0.3, "reach": 0.25, "conversion": 0.2, "overlap": 0.15,
                                   "access": 0.1}}}}, "overlap"),
    ({"tasks": {"c3": {"demand_stage": "XX"}}}, "demand_stage"),
    ({"tasks": {"m2a": {"stage_order": ["T", "D", "Tx", "R", "Z"]}}}, "no codes"),
    ({"run": {"data_end": "2027-01-31"}}, "data_end"),
    ({"run": {"as_of_date": "30/11/2026"}}, "as_of_date"),
    ({"storage": {"access": "ftp"}}, "storage.access"),
    ({"input": {"mode": "source"}}, "sources"),
    ({"tasks": {"c2": {"linked_doctors": "everyone"}}}, "linked_doctors"),
])
def test_validation_rejects_bad_values(override, msg):
    with pytest.raises(C.ConfigError, match=msg):
        C.load_config("local", overrides=copy.deepcopy(override))


def test_dag_cycle_is_rejected(cfg):
    bad = copy.deepcopy(cfg)
    bad.orchestration["activities"][0]["dependencies"] = ["m2a_02"]
    with pytest.raises(C.ConfigError, match="cycle"):
        C.validate(bad)


def test_unknown_task_and_missing_env():
    cfg = C.load_config("local")
    with pytest.raises(C.ConfigError):
        cfg.task("zz")
    with pytest.raises(C.ConfigError):
        C.load_config("does_not_exist")


def test_reference_lookups(cfg):
    assert cfg.specialty_group()["HEP"] == "GIHEP" and cfg.same_day_rank()["PCP_IM"] == 1
    assert "HEP" in cfg.plan_requirements()["Hepatologist prescribes"]
    assert cfg.stage_codes()["R"]["RX"] == ["REZDIFFRA"]
    assert cfg.abbreviations()["ctr"] == "center"
