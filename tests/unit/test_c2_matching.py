"""C2 entity resolution (docs/methods/matching.md)."""
import pandas as pd

from renewal.c2.pipeline import normalise, resolve_sites
from renewal.config import load_config

AB = load_config("local").abbreviations()
SM = {"threshold": 90, "review_band": 15, "address_weight": 0.6, "min_name_score_for_exact_address": 50}


def test_normalise():
    assert normalise("Lakeside Med Ctr, 12 Main St", AB) == "lakeside medical center 12 main street"
    assert normalise("Lakeside G.I. Assoc.", AB) == "lakeside gi associates"


def test_resolve_sites_match_and_review():
    hcos = pd.DataFrame({"hco_id": ["H1", "H2"], "hco_name": ["Lakeside Main Hospital", "Riverside Medical Center"],
                         "address": ["12 Main Street", "1 River Road"]})
    sites = pd.DataFrame({"device_id": ["D1", "D2"], "site_name": ["Lakeside Med Ctr", "Unknown Van"],
                          "site_address": ["12 Main St", "Somewhere"]})
    r = resolve_sites(sites, hcos, SM, AB).set_index("device_id")
    assert r.loc["D1", "hco_id"] == "H1" and r.loc["D1", "method"].startswith("exact address")
    assert r.loc["D2", "hco_id"] == "" and r.loc["D2", "method"].startswith("review")
