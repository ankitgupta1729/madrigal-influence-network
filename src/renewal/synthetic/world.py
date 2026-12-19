"""
world.py -- ONE invented ("synthetic") world shared by every renewal task.

Why one world: the tasks feed each other (M2a -> M3a -> C3, C2 -> C3, M3a-01 -> C4). With one dataset, every task
reads the real output of the task before it, exactly as in production. Everything is made up: people, NPIs, hospitals,
patients, plans, devices, dates. Deterministic: the same seed gives byte-identical files.

Input tables written (and the real source each one imitates):

  hcos.csv            24 hospitals / clinics          HCO reference list (+ health system, address, ZIP)
  hcps.csv            ~99 doctors                     t_dim_demographics__c (specialty, reference parent, status)
  patients.csv        patients (INTERNAL ONLY)        patient dimension: birth year, home area, plan
  claims.csv          one row per claim event         claims (Forian today) + a facility column (Purple-Lab-style)
  device_tests.csv    Velacur device feed             test, date, site as typed by the device, ordering doctor
  areas.csv           ZIP-like areas                  population, location (catchments, C3)
  area_plan_lives.csv lives per area and plan         Market Access coverage (C3 access factor)
  plan_rules.csv      payer specialist / test rules   C4-01 Market Access table (effective-dated)
  site_ops.csv        operations data per HCO          C3 eligibility: capacity, readiness, lead time, device
  answer_key.json     what was planted (TESTS ONLY -- the pipeline never reads it)

Run:  python -m renewal.synthetic.world [out_dir] [--seed N]      (writes the CSVs; the notebooks call build())
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import os
from datetime import date, timedelta

import numpy as np

from renewal.utils import make_npi

DATA_START = date(2025, 1, 1)
DATA_END = date(2026, 10, 31)

METROS = [
    # key, label, region, state, centre, ZIP prefix
    ("A", "Lakeside", "Northeast", "MA", (42.36, -71.06), "021"),
    ("B", "Prairie City", "Midwest", "IL", (41.88, -87.63), "606"),
    ("C", "Bayview", "West", "CA", (37.77, -122.42), "941"),
]

# id, name, street, metro, system id, system name, kind
HCOS = [
    ("H1", "Lakeside Main Hospital", "12 Main Street", "A", "SYS1", "Lakeside Health System", "hospital"),
    ("H2", "Lakeside North Hospital", "400 North Avenue", "A", "SYS1", "Lakeside Health System", "hospital"),
    ("H4", "Oak Street Clinic", "88 Oak Street", "A", "SYS3", "Oak Street (independent)", "clinic"),
    ("H5", "Hillcrest Liver Center", "5 Hillcrest Road", "A", "SYS4", "Hillcrest Partners", "liver"),
    ("H11", "Harbor View Medical Group", "210 Harbor Boulevard", "A", "SYS1", "Lakeside Health System", "clinic"),
    ("H12", "Elm Park Family Practice", "17 Elm Park Drive", "A", "SYS5", "Elm Park (independent)", "family"),
    ("H13", "Beacon Endocrine Associates", "73 Beacon Street", "A", "SYS4", "Hillcrest Partners", "endo"),
    ("H14", "Quarry Hill Digestive Health", "9 Quarry Hill Lane", "A", "SYS6", "Quarry Hill (independent)", "gi"),
    ("H3", "Riverside Medical Center", "1 River Road", "B", "SYS2", "Riverside Health", "hospital"),
    ("H6", "Pine Valley GI", "300 Pine Valley Parkway", "B", "SYS2", "Riverside Health", "gi"),
    ("H7", "Prairie General Hospital", "2500 Prairie Avenue", "B", "SYS7", "Prairie Health", "hospital"),
    ("H15", "Lakeshore Liver Institute", "640 Lakeshore Drive", "B", "SYS7", "Prairie Health", "liver"),
    ("H16", "Westfield Family Medicine", "77 Westfield Road", "B", "SYS8", "Westfield (independent)", "family"),
    ("H17", "Northbrook Endocrinology", "150 Northbrook Court", "B", "SYS2", "Riverside Health", "endo"),
    ("H18", "Southgate Community Clinic", "31 Southgate Street", "B", "SYS9", "Southgate (independent)", "clinic"),
    ("H19", "Cedar Grove Medical Plaza", "908 Cedar Grove Avenue", "B", "SYS7", "Prairie Health", "clinic"),
    ("H8", "Bayview University Health", "500 University Way", "C", "SYS10", "Bayview University", "hospital"),
    ("H9", "Golden Gate Digestive Care", "45 Golden Gate Avenue", "C", "SYS11", "Golden Gate (independent)", "gi"),
    ("H10", "Sunset Family Medicine", "1200 Sunset Boulevard", "C", "SYS12", "Sunset (independent)", "family"),
    ("H20", "Mission Bay Liver Clinic", "60 Mission Bay Street", "C", "SYS10", "Bayview University", "liver"),
    ("H21", "Twin Peaks Endocrine Group", "33 Twin Peaks Road", "C", "SYS13", "Twin Peaks (independent)", "endo"),
    ("H22", "Presidio Medical Center", "2 Presidio Avenue", "C", "SYS14", "Presidio Health", "hospital"),
    ("H23", "Marina Primary Care", "18 Marina Boulevard", "C", "SYS14", "Presidio Health", "family"),
    ("H24", "Ocean Park Health Center", "720 Ocean Park Drive", "C", "SYS15", "Ocean Park (independent)", "clinic"),
]
# existing Velacur devices (site HCO, how the device feed spells the site, capture probability = share billed)
DEVICES = [
    ("DEV-01", "H5", "Hillcrest Liver Ctr", "5 Hillcrest Rd", 0.80),
    ("DEV-02", "H1", "Lakeside Med Ctr", "12 Main St", 0.65),
    ("DEV-03", "H6", "Pine Valley G.I.", "300 Pine Valley Pkwy", 0.40),
    ("DEV-04", "H15", "Lakeshore Liver Inst", "640 Lakeshore Dr", 0.75),
    ("DEV-05", "H20", "Mission Bay Liver Clin.", "60 Mission Bay St", 0.85),
    ("DEV-06", None, "Mobile Unit 3", "Various", 0.50),     # no fixed HCO: must go to manual review in C2-01
]

FIRST = ["Asha", "Ben", "Carla", "Dev", "Elena", "Farid", "Grace", "Hiro", "Ines", "Jamal", "Kavya", "Liam", "Maya",
         "Noah", "Olga", "Pavel", "Quinn", "Rosa", "Sanjay", "Tara", "Umar", "Vera", "Wei", "Ximena", "Yusuf", "Zoe"]
LAST = ["Rao", "Khan", "Chen", "Patel", "Gomez", "Ortiz", "Singh", "Brown", "Lee", "Novak", "Haddad", "Ito", "Silva",
        "Moreau", "Kowalski", "Mensah", "Larsen", "Duarte", "Fischer", "Okafor", "Reyes", "Tanaka", "Varga", "Walsh"]

ENDO_TYPES = ["partnered"] * 6 + ["spread"] * 2 + ["weak"] * 2 + ["isolate"] * 2 + ["low"] * 2
GI_SPECS = ["HEP", "GI", "GI", "HEP", "GI", "APP_GI", "APP_HEP", "GI"]
GI_POPULARITY = [5.0, 4.0, 1.6, 1.3, 1.0, 0.6, 0.6, 0.8]

PLANS = {
    "Northeast": [("Atlas Commercial PPO", 0.55), ("Summit HMO", 0.30), ("Harbor Medicaid", 0.15)],
    "Midwest": [("Meridian Medicare Advantage", 0.50), ("Atlas Commercial PPO", 0.35), ("Harbor Medicaid", 0.15)],
    "West": [("Harbor Medicaid", 0.50), ("Summit HMO", 0.35), ("Atlas Commercial PPO", 0.15)],
}
PLAN_RULES = [
    ("Atlas Commercial PPO", "Northeast", "GI or hepatologist prescribes", "Velacur accepted", "2026-01-01", ""),
    ("Summit HMO", "Northeast", "Any specialist", "FIB-4 + elastography", "2026-01-01", ""),
    ("Harbor Medicaid", "Northeast", "Any specialist", "Velacur accepted", "2026-01-01", ""),
    ("Meridian Medicare Advantage", "Midwest", "Hepatologist prescribes", "FIB-4 + elastography", "2026-01-01", ""),
    ("Atlas Commercial PPO", "Midwest", "Any specialist", "Velacur accepted", "2026-01-01", ""),
    ("Harbor Medicaid", "West", "Hepatologist prescribes", "Biopsy or elastography", "2026-01-01", ""),
    ("Summit HMO", "West", "GI or hepatologist prescribes", "Velacur accepted", "2026-01-01", ""),
    ("Harbor Medicaid", "Midwest", "Hepatologist prescribes", "Biopsy only", "2024-01-01", "2025-12-31"),  # expired
    ("Atlas Commercial PPO", "West", "Hepatologist prescribes", "Velacur accepted", "2027-03-01", ""),     # future
]


def jitter(rng, lat, lon, km):
    r = km * math.sqrt(rng.random())
    t = 2 * math.pi * rng.random()
    return (round(lat + r * math.cos(t) / 111.0, 4),
            round(lon + r * math.sin(t) / (111.0 * math.cos(math.radians(lat))), 4))


def dist_km(a, b):
    la1, lo1, la2, lo2 = map(math.radians, (a[0], a[1], b[0], b[1]))
    h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 2 * 6371.0 * math.asin(math.sqrt(h))


def build(seed: int = 20261217):
    rng = np.random.default_rng(seed)
    key = {"c4_endo_type": {}, "m3a_planted": {}, "c2_site_match": {}, "c2_capture_prob": {}, "excluded_patients": 0}
    names = set()

    def new_name():
        while True:
            n = f"{FIRST[rng.integers(len(FIRST))]} {LAST[rng.integers(len(LAST))]}"
            if n not in names:
                names.add(n)
                return "Dr. " + n

    # ------------------------------------------------------------------ places
    hcos, hco_pos, areas, area_plan = [], {}, [], []
    metro_of = {}
    for mkey, mlabel, region, state, centre, zp in METROS:
        mh = [h for h in HCOS if h[3] == mkey]
        for i, (hid, name, street, _, sid, sname, kind) in enumerate(mh):
            pos = jitter(rng, *centre, 22)
            hco_pos[hid] = pos
            metro_of[hid] = mkey
            hcos.append(dict(hco_id=hid, hco_npi=make_npi(500000 + int(hid[1:]) * 7), hco_name=name,
                             address=street, zip=f"{zp}{i + 1:02d}", metro=mlabel, region=region, state=state,
                             latitude=pos[0], longitude=pos[1], system_id=sid, system_name=sname, kind=kind))
        for j in range(14):
            pos = jitter(rng, *centre, 45)
            aid = f"{zp}{j + 31:02d}"
            pop = int(rng.integers(6000, 60000))
            areas.append(dict(area_id=aid, metro=mlabel, region=region, latitude=pos[0], longitude=pos[1],
                              population=pop))
            shares = np.array([s for _, s in PLANS[region]]) * rng.uniform(0.7, 1.3, len(PLANS[region]))
            shares = shares / shares.sum()
            for (plan, _), s in zip(PLANS[region], shares):
                area_plan.append(dict(area_id=aid, payer_plan=plan, lives=int(round(pop * 0.6 * s))))

    # ------------------------------------------------------------------ doctors
    hcps, docs = [], {}
    serial = 10000

    def add_doc(spec, group, mkey, home, extra=None):
        nonlocal serial
        serial += 1
        npi = make_npi(serial)
        m = [x for x in METROS if x[0] == mkey][0]
        pos = jitter(rng, *hco_pos[home], 5)
        mh = [h[0] for h in HCOS if h[3] == mkey and h[0] != home]
        r = dict(hcp_npi=npi, full_name=new_name(), madrigal_specialty=spec, metro=m[1], region=m[2], state=m[3],
                 latitude=pos[0], longitude=pos[1], primary_parent_vid=home, status="Active",
                 _group=group, _home=home, _second=None, _s2=0.0, _metro=mkey,
                 _start=DATA_START + timedelta(days=int(rng.integers(0, 300))))
        u = rng.random()
        if u < 0.28:                                       # works part-time at a second HCO (BR-05 "multi")
            r["_second"] = mh[int(rng.integers(len(mh)))]
            r["_s2"] = float(rng.uniform(0.30, 0.45))
        elif u < 0.45:                                     # small side work (stays "single")
            r["_second"] = mh[int(rng.integers(len(mh)))]
            r["_s2"] = float(rng.uniform(0.05, 0.18))
        if extra:
            r.update(extra)
        hcps.append(r)
        docs.setdefault(mkey, {}).setdefault(group, []).append(r)
        return r

    for mkey, *_ in METROS:
        mh = [h for h in HCOS if h[3] == mkey]
        gi_homes = [h[0] for h in mh if h[6] in ("liver", "gi", "hospital")]
        endo_homes = [h[0] for h in mh if h[6] in ("endo", "hospital", "clinic")]
        pcp_homes = [h[0] for h in mh if h[6] in ("family", "clinic", "hospital")]
        for i, spec in enumerate(GI_SPECS):
            r = add_doc(spec, "GIHEP", mkey, gi_homes[i % len(gi_homes)])
            r["_pop"] = GI_POPULARITY[i]
        for i, et in enumerate(ENDO_TYPES):
            r = add_doc("APP_ENDO" if i in (7, 12) else "ENDO", "ENDO", mkey, endo_homes[i % len(endo_homes)])
            r["_type"] = et
            key["c4_endo_type"][r["hcp_npi"]] = et
        for i in range(10):
            add_doc("PCP_IM" if i % 3 else "NON_SPEC", "PCP", mkey, pcp_homes[i % len(pcp_homes)])
        # a doctor with very few claims (BR-05 Rule 1) and one with a reference-parent mismatch / inactive status
        rare = add_doc("PCP_IM", "RARE", mkey, pcp_homes[0])
        key["m3a_planted"][rare["hcp_npi"]] = "rule1_low_claims"
        docs[mkey]["PCP"][1]["status"] = "Inactive"
        key["m3a_planted"][docs[mkey]["PCP"][1]["hcp_npi"]] = "inactive"
        mis = docs[mkey]["ENDO"][3]
        other = [h[0] for h in mh if h[0] not in (mis["_home"], mis["_second"])][0]
        mis["primary_parent_vid"] = other
        key["m3a_planted"][mis["hcp_npi"]] = "reference_mismatch"
        docs[mkey]["PCP"][4]["primary_parent_vid"] = ""          # no reference parent
        if mkey == "A":                                           # "Dr. Lee": only bills through an organisation
            lee = add_doc("NON_SPEC", "LEE", mkey, pcp_homes[0])  # that is not in the HCO list, no reference parent
            lee["primary_parent_vid"] = ""
            key["m3a_planted"][lee["hcp_npi"]] = "unaffiliated"
    for r in hcps:
        if r["_second"] and r["_s2"] >= 0.30:
            key["m3a_planted"].setdefault(r["hcp_npi"], "multi_second_hco")

    # ------------------------------------------------------------------ patients, claims, device tests
    patients, claims, dtests = [], [], []
    pid = 0
    span = (DATA_END - DATA_START).days
    dev_by_metro = {}
    for dev_id, hid, sname, saddr, capp in DEVICES:
        mk = metro_of[hid] if hid else "B"
        dev_by_metro.setdefault(mk, []).append((dev_id, hid, sname, saddr, capp))
        key["c2_site_match"][sname] = hid or "REVIEW"
        key["c2_capture_prob"][dev_id] = capp
    test_counter = 0

    def facility_for(doc):
        if doc["_second"] and rng.random() < doc["_s2"]:
            return doc["_second"]
        return doc["_home"]

    def claim(p, doc, d, ctype, code, plan, facility=None):
        if d > DATA_END:
            return
        claims.append(dict(patient_id=p, hcp_npi=doc["hcp_npi"], facility_id=facility or facility_for(doc),
                           event_date=d.isoformat(), code_type=ctype, code=code, payer_plan=plan))

    def near(cands, pos, scale, weights=None):
        d = np.array([dist_km(pos, (c["latitude"], c["longitude"])) for c in cands])
        w = np.exp(-d / scale) * (np.asarray(weights) if weights is not None else 1.0)
        return cands[int(rng.choice(len(cands), p=w / w.sum()))]

    def area_near(pos, metro_label):
        ma = [a for a in areas if a["metro"] == metro_label]
        return near(ma, pos, 15.0)

    def new_patient(region, pos, metro_label, adult=True):
        nonlocal pid
        pid += 1
        p = f"P{pid:05d}"
        names_, probs = zip(*PLANS[region])
        plan = names_[int(rng.choice(len(names_), p=np.array(probs)))]
        a = area_near(pos, metro_label)
        by = int(rng.integers(1945, 1995)) if adult else int(rng.integers(2009, 2012))
        patients.append(dict(patient_id=p, birth_year=by, area_id=a["area_id"], payer_plan=plan))
        return p, plan, a

    def do_test(p, plan, a, tester, d, mkey):
        """A liver test. Near a Velacur device, often a device test (device feed + claim only if billed)."""
        nonlocal test_counter
        devs = [x for x in dev_by_metro.get(mkey, []) if x[1] and
                dist_km((a["latitude"], a["longitude"]), hco_pos[x[1]]) <= 35]
        if devs and rng.random() < 0.55:
            dev_id, hid, sname, saddr, capp = devs[int(rng.integers(len(devs)))]
            test_counter += 1
            ttype = "VCTE" if rng.random() < 0.9 else "SWE"
            dtests.append(dict(test_id=f"T{test_counter:06d}", device_id=dev_id, site_name=sname,
                               site_address=saddr, test_date=d.isoformat(), test_type=ttype,
                               ordering_npi=tester["hcp_npi"], patient_area=a["area_id"]))
            if rng.random() < capp:
                claim(p, tester, d, "PX", "91200", plan, facility=hid)
        elif rng.random() < 0.45:
            claim(p, tester, d, "PX", "76981", plan)
        else:
            claim(p, tester, d, "LAB", "FIB4", plan)
        if rng.random() < 0.25:                                     # repeat test: must be ignored by M2a
            claim(p, tester, d + timedelta(days=int(rng.integers(5, 40))), "LAB", "FIB4", plan)

    for mkey, mlabel, region, _state, centre, _zp in METROS:
        gis, pcps, endos = docs[mkey]["GIHEP"], docs[mkey]["PCP"], docs[mkey]["ENDO"]
        gi_pop = [g["_pop"] for g in gis]
        for endo in endos:
            et = endo["_type"]
            epos = (endo["latitude"], endo["longitude"])
            primary = near(gis, epos, 20.0, gi_pop)
            secondary = [g for g in gis if g is not primary][int(rng.integers(len(gis) - 1))]
            spread = [gis[i] for i in rng.choice(len(gis), 5, replace=False)]
            fav = [near(pcps, epos, 10.0) for _ in range(3)]
            n = int(rng.integers(8, 15)) if et == "low" else int(rng.integers(32, 60))
            weak_send = set(rng.choice(n, size=int(rng.integers(1, 3)), replace=False)) if et == "weak" else set()
            for j in range(n):
                p, plan, a = new_patient(region, epos, mlabel)
                lo = max(0, (endo["_start"] - DATA_START).days)
                d_endo = DATA_START + timedelta(days=int(rng.integers(min(lo + 30, span - 60), span - 20)))
                tester = endo
                if rng.random() < 0.85:
                    tester = fav[int(rng.integers(3))] if rng.random() < 0.8 else pcps[int(rng.integers(len(pcps)))]
                    t0 = d_endo - timedelta(days=int(rng.integers(5, 60)))
                    do_test(p, plan, a, tester, t0, mkey)
                    claim(p, tester, t0, "OV", "99214", plan)
                else:
                    do_test(p, plan, a, endo, d_endo, mkey)
                diagnosed = rng.random() < 0.75
                claim(p, endo, d_endo, "DX", "K75.81" if diagnosed else "K76.0", plan)
                treated_at = None
                if diagnosed and rng.random() < 0.5:
                    treated_at = d_endo + timedelta(days=int(rng.integers(10, 60)))
                    claim(p, endo, treated_at, "RX", "WEGOVY" if rng.random() < 0.6 else "OZEMPIC", plan)
                if rng.random() < 0.3:
                    claim(p, endo, d_endo + timedelta(days=int(rng.integers(20, 90))), "OV", "99214", plan)
                send = {"partnered": 0.55, "spread": 0.5, "weak": 0.0, "isolate": 0.0, "low": 0.4}[et]
                if rng.random() < send or j in weak_send:
                    gi = (spread[int(rng.integers(5))] if et == "spread"
                          else primary if rng.random() < 0.82 else secondary)
                    u = rng.random()
                    if u < 0.08:
                        d_gi = d_endo
                    elif u < 0.18:
                        d_gi = d_endo - timedelta(days=int(rng.integers(10, 60)))
                    else:
                        d_gi = d_endo + timedelta(days=int(rng.integers(7, 90)))
                    claim(p, gi, d_gi, "DX" if diagnosed else "OV", "K75.81" if diagnosed else "99214", plan)
                    gi_dev = [x for x in dev_by_metro.get(mkey, []) if x[1] == gi["_home"]]
                    if gi_dev and rng.random() < 0.5:                 # liver/GI site: GI orders a staging scan
                        dev_id, hid, sname, saddr, capp = gi_dev[0]
                        test_counter += 1
                        dtests.append(dict(test_id=f"T{test_counter:06d}", device_id=dev_id, site_name=sname,
                                           site_address=saddr, test_date=d_gi.isoformat(), test_type="VCTE",
                                           ordering_npi=gi["hcp_npi"], patient_area=a["area_id"]))
                        if rng.random() < capp:
                            claim(p, gi, d_gi, "PX", "91200", plan, facility=hid)
                    if diagnosed and rng.random() < 0.30 + 0.07 * gi["_pop"]:
                        d_r = max(d_gi, treated_at or d_gi) + timedelta(days=int(rng.integers(14, 100)))
                        claim(p, gi, d_r, "RX", "REZDIFFRA", plan)
                        if rng.random() < 0.7:
                            claim(p, gi, d_r + timedelta(days=3), "SP", "REZDIFFRA", plan)
                if et in ("partnered", "spread", "low") and rng.random() < 0.15:
                    claim(p, gis[int(rng.integers(len(gis)))],
                          d_endo + timedelta(days=int(rng.integers(3, 120))), "OV", "99214", plan)
                if rng.random() < 0.04:
                    claim(p, endo, d_endo + timedelta(days=2), "DX", "K70.30" if rng.random() < 0.5 else "B18.2",
                          plan)
                    key["excluded_patients"] += 1
        # PCP -> GI/Hep patients (no endo)
        for _ in range(170):
            pcp = pcps[int(rng.integers(len(pcps)))]
            ppos = (pcp["latitude"], pcp["longitude"])
            adult = rng.random() > 0.02
            p, plan, a = new_patient(region, ppos, mlabel, adult)
            if not adult:
                key["excluded_patients"] += 1
            gi = near(gis, ppos, 15.0, gi_pop)
            d0 = DATA_START + timedelta(days=int(rng.integers(max(0, (pcp["_start"] - DATA_START).days), span - 30)))
            do_test(p, plan, a, pcp, d0, mkey)
            claim(p, pcp, d0, "OV", "99214", plan)
            d1 = d0 + timedelta(days=int(rng.integers(5, 50)))
            dx = rng.random() < 0.7
            claim(p, gi, d1, "DX" if dx else "OV", "K75.81" if dx else "99214", plan)
            if dx and rng.random() < 0.25 + 0.06 * gi["_pop"]:
                d2 = d1 + timedelta(days=int(rng.integers(14, 120)))
                claim(p, gi, d2, "RX", "REZDIFFRA", plan)
                if rng.random() < 0.7:
                    claim(p, gi, d2 + timedelta(days=3), "SP", "REZDIFFRA", plan)
        if mkey == "A":
            lee = docs[mkey]["LEE"][0]
            for _ in range(6):
                p, plan, a = new_patient(region, (lee["latitude"], lee["longitude"]), mlabel)
                d = DATA_START + timedelta(days=int(rng.integers(400, span)))
                claim(p, lee, d, "OV", "99214", plan, facility="ORG-LEE-FP")
                claim(p, lee, d, "LAB", "FIB4", plan, facility="ORG-LEE-FP")
        # the rare doctor: 3 patients only
        rare = docs[mkey]["RARE"][0]
        for _ in range(3):
            p, plan, a = new_patient(region, (rare["latitude"], rare["longitude"]), mlabel)
            claim(p, rare, DATA_START + timedelta(days=int(rng.integers(30, span))), "OV", "99214", plan)
        # device-only walk-in tests (test volume; ordered by PCPs, no claims follow-up)
        for dev_id, hid, sname, saddr, capp in dev_by_metro.get(mkey, []):
            n_walk = 140 if hid else 60
            for _ in range(n_walk):
                test_counter += 1
                orderer = pcps[int(rng.integers(len(pcps)))]
                site_pos = hco_pos[hid] if hid else centre
                a = area_near(site_pos, mlabel)
                d = DATA_START + timedelta(days=int(rng.integers(0, span)))
                dtests.append(dict(test_id=f"T{test_counter:06d}", device_id=dev_id, site_name=sname,
                                   site_address=saddr, test_date=d.isoformat(),
                                   test_type="VCTE" if rng.random() < 0.85 else
                                   ("FIB-4" if rng.random() < 0.5 else ("ELF" if rng.random() < 0.7 else "XX-9")),
                                   ordering_npi=orderer["hcp_npi"], patient_area=a["area_id"]))
                if hid and dtests[-1]["test_type"] in ("VCTE", "SWE") and rng.random() < capp:
                    p, plan, _ = new_patient(METROS[[m[0] for m in METROS].index(mkey)][2], site_pos, mlabel)
                    claim(p, orderer, d, "PX", "91200", plan, facility=hid)

    # ------------------------------------------------------------------ data-quality traps
    some = hcps[0]
    claims += [
        dict(patient_id="P90001", hcp_npi="BS0584284", facility_id="H1", event_date="2026-03-02", code_type="DX",
             code="K75.81", payer_plan="Atlas Commercial PPO"),                     # not an NPI (DEA-like)
        dict(patient_id="P90001", hcp_npi="1000000013", facility_id="H1", event_date="2026-03-09", code_type="OV",
             code="99214", payer_plan="Atlas Commercial PPO"),                      # fails the Luhn check
        dict(patient_id="P90002", hcp_npi=some["hcp_npi"], facility_id=some["_home"], event_date="2027-01-15",
             code_type="DX", code="K75.81", payer_plan="Atlas Commercial PPO"),     # after the snapshot date
        dict(patient_id="P90003", hcp_npi=hcos[0]["hco_npi"], facility_id="H1", event_date="2026-04-01",
             code_type="OV", code="99214", payer_plan="Summit HMO"),                # an organisation as the doctor
        dict(patient_id="P90004", hcp_npi=some["hcp_npi"], facility_id="ORG-LEE-FP", event_date="2026-05-05",
             code_type="OV", code="99214", payer_plan="Summit HMO"),                # facility not in the HCO list
    ]
    patients += [dict(patient_id=x, birth_year=1970, area_id=areas[0]["area_id"], payer_plan="Summit HMO")
                 for x in ("P90001", "P90002", "P90003", "P90004")]

    site_ops = []
    dev_hcos = {d[1] for d in DEVICES if d[1]}
    for h in hcos:
        has = h["hco_id"] in dev_hcos
        site_ops.append(dict(hco_id=h["hco_id"], has_device="Y" if has else "N",
                             ready="N" if h["hco_id"] in ("H12", "H18") else "Y",
                             capacity_tests_per_week=int(rng.integers(6, 40)),
                             lead_time_weeks=int(rng.integers(2, 9))))

    claims.sort(key=lambda c: (c["patient_id"], c["event_date"], c["hcp_npi"], c["code_type"], c["code"]))
    for i, c in enumerate(claims):
        c["claim_id"] = f"C{i + 1:06d}"
    claims = [{k: c[k] for k in ("claim_id", "patient_id", "hcp_npi", "facility_id", "event_date", "code_type",
                                 "code", "payer_plan")} for c in claims]
    dtests.sort(key=lambda t: t["test_id"])
    out_hcps = [{k: v for k, v in r.items() if not k.startswith("_")} for r in hcps]
    rules = [dict(plan=p, region=r, requirement=q, test_acceptance=t, source="Market Access (synthetic)",
                  effective_from=f, effective_to=e) for p, r, q, t, f, e in PLAN_RULES]
    key["doctor_homes"] = {r["hcp_npi"]: {"home": r["_home"], "second": r["_second"], "s2": round(r["_s2"], 3)}
                           for r in hcps}
    return dict(hcos=hcos, hcps=out_hcps, patients=patients, claims=claims, device_tests=dtests, areas=areas,
                area_plan_lives=area_plan, plan_rules=rules, site_ops=site_ops), key


def write(tables: dict, key: dict, out_dir: str):
    os.makedirs(out_dir, exist_ok=True)
    for name, rows in tables.items():
        with open(os.path.join(out_dir, f"{name}.csv"), "w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()), lineterminator="\n")
            w.writeheader()
            w.writerows(rows)
    with open(os.path.join(out_dir, "answer_key.json"), "w", encoding="utf-8") as fh:
        json.dump(key, fh, indent=1, sort_keys=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("out_dir", nargs="?", default=os.path.join("data", "synthetic"))
    ap.add_argument("--seed", type=int, default=20261217)
    a = ap.parse_args()
    tables, key = build(a.seed)
    write(tables, key, a.out_dir)
    print("  ".join(f"{k}={len(v)}" for k, v in tables.items()), "->", a.out_dir)


if __name__ == "__main__":
    main()
