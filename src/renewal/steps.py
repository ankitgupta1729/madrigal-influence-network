"""
steps.py -- registry of every pipeline step: notebook name -> the function the notebook calls.

The notebooks are thin: each calls one function from here (or the task modules) between start() and finish().
The same registry lets scripts/run_pipeline.py run the whole DAG in one Python process (fast CI), while
tests/integration/test_notebooks.py executes the real notebooks with papermill.
"""
from __future__ import annotations

from renewal.c2 import pipeline as c2
from renewal.c3 import pipeline as c3
from renewal.c4 import pipeline as c4
from renewal.foundation import medallion, phase1
from renewal.m2a import pipeline as m2a
from renewal.m3a import pipeline as m3a

STEPS = {
    "nb_00_generate_synthetic_bronze": medallion.generate_synthetic_bronze,
    "nb_01_bronze_to_silver": medallion.build_silver,
    "nb_02_phase1_network": phase1.run,
    "m2a_01_definitions": m2a.definitions,
    "m2a_02_episodes_funnel": m2a.episodes,
    "m2a_03_conversion_survival": m2a.conversion_survival,
    "m2a_04_maturity_stats": m2a.maturity_stats,
    "m3a_01_hcp_hco_mapping": m3a.hcp_hco_mapping,
    "m3a_02_handoffs": m3a.handoffs,
    "m3a_03_hco_graph": m3a.hco_graph,
    "m3a_04_handover_c3": m3a.handover_c3,
    "c2_01_profile_capture": c2.profile_capture,
    "c2_02_conversion": c2.conversion,
    "c2_03_adoption": c2.adoption,
    "c2_04_handover_c3": c2.handover_c3,
    "c4_01_plan_rules": c4.plan_rules,
    "c4_02_subnetwork_hubs": c4.subnetwork_hubs,
    "c4_03_gaps_candidates": c4.gaps_candidates,
    "c4_04_evidence_pack": c4.evidence_pack,
    "c3_01_factors_eligibility": c3.factors_eligibility,
    "c3_02_placement_engine": c3.placement_engine,
}
