#!/usr/bin/env python
"""Export lakehouse tables to CSV (default: every gold table) -- for review, the demo app, or diffing two runs.

    python scripts/export_tables.py                         # gold -> outputs/gold/<table>.csv
    python scripts/export_tables.py --layer silver --out outputs/silver --include-internal
    python scripts/export_tables.py --tables gold.c4_partner_hubs gold.c4_endo_gaps

Internal tables (patient-level, tables.yaml internal: true) are skipped unless --include-internal is given.
"""
from __future__ import annotations

import argparse
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src"))

from renewal.config import load_config  # noqa: E402
from renewal.lakehouse import Lakehouse  # noqa: E402
from renewal.runtime import get_spark  # noqa: E402


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--env", default=os.environ.get("RENEWAL_ENV", "local"))
    ap.add_argument("--config-dir", default=None)
    ap.add_argument("--layer", default="gold", choices=["bronze", "silver", "gold"])
    ap.add_argument("--tables", nargs="*", default=None, help="logical names, e.g. gold.c4_partner_hubs")
    ap.add_argument("--out", default=None)
    ap.add_argument("--include-internal", action="store_true")
    a = ap.parse_args(argv)
    cfg = load_config(env=a.env, config_dir=a.config_dir)
    lake = Lakehouse(get_spark(cfg), cfg)
    names = a.tables or [f"{a.layer}.{k}" for k in cfg.tables[a.layer]]
    n = 0
    for logical in names:
        layer, key = logical.split(".", 1)
        meta = cfg.tables[layer][key]
        if meta.get("internal") and not a.include_internal:
            print(f"skip   {logical} (internal: patient-level)")
            continue
        if not lake.exists(logical):
            print(f"absent {logical}")
            continue
        out_dir = a.out or os.path.join("outputs", layer)
        os.makedirs(out_dir, exist_ok=True)
        df = lake.read_pandas(logical)
        df.to_csv(os.path.join(out_dir, f"{key}.csv"), index=False, float_format="%.10g", lineterminator="\n")
        print(f"wrote  {logical:<40} {len(df):>7} rows")
        n += 1
    print(f"{n} tables exported")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
