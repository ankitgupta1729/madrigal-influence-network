#!/usr/bin/env python
"""Deploy to a Fabric workspace with the Fabric CLI (`fab`, pip package ms-fabric-cli). Dry run by default.

    python scripts/fabric_deploy.py                          # print every fab command (nothing changes)
    python scripts/fabric_deploy.py --execute                # create lakehouses, upload the wheel, import notebooks
    python scripts/fabric_deploy.py --execute --run          # ... and run nb_99_run_all as a Fabric job (waits)
    python scripts/fabric_deploy.py --workspace "Renewal-Dev" --execute --upload-config

Before --execute: `make wheel items` (or the script builds them), and sign in once: `fab auth login`
(interactive) or with a service principal (docs/fabric-setup.md). Re-running is safe: existing lakehouses and
folders are kept; notebooks are overwritten (-f); the wheel is replaced.
"""
from __future__ import annotations

import argparse
import glob
import os
import shlex
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))

from renewal.config import load_config  # noqa: E402


def read_dotenv(path: str) -> dict:
    """KEY=VALUE lines of a .env file (comments and blank lines ignored; quotes stripped)."""
    out: dict = {}
    if os.path.exists(path):
        for line in open(path, encoding="utf-8"):
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                out[k.strip()] = v.strip().strip('"').strip("'")
    return out


class Fab:
    def __init__(self, execute: bool):
        self.execute = execute

    def __call__(self, *args: str, check: bool = True) -> int:
        cmd = ["fab", *args]
        print(("$ " if self.execute else "[dry-run] ") + " ".join(shlex.quote(c) for c in cmd), flush=True)
        if not self.execute:
            return 0
        r = subprocess.run(cmd)
        if check and r.returncode != 0:
            raise SystemExit(f"command failed ({r.returncode}): {' '.join(cmd)}")
        return r.returncode

    def exists(self, path: str) -> bool:
        if not self.execute:
            return False
        r = subprocess.run(["fab", "exists", path], capture_output=True, text=True)
        return r.returncode == 0 and "true" in r.stdout.lower()


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--env", default="fabric", help="environment file whose storage section names the lakehouses")
    ap.add_argument("--workspace", default=None, help="workspace name (default: storage.workspace)")
    ap.add_argument("--code-lakehouse", default="bronze", choices=["bronze", "silver", "gold"],
                    help="lakehouse whose Files/code folder holds the wheel")
    ap.add_argument("--no-folders", action="store_true", help="import notebooks at the workspace root")
    ap.add_argument("--upload-config", action="store_true", help="also copy config/ to Files/config (then pass config_dir)")
    ap.add_argument("--run", action="store_true", help="run nb_99_run_all as a job after deploying")
    ap.add_argument("--login-from-env", action="store_true",
                    help="sign in as the service principal in FAB_TENANT_ID / FAB_CLIENT_ID / FAB_CLIENT_SECRET (.env)")
    ap.add_argument("--execute", action="store_true", help="actually run the commands (default: dry run)")
    a = ap.parse_args(argv)

    cfg = load_config(env=a.env)
    st = cfg.storage
    ws = a.workspace or os.environ.get("FABRIC_WORKSPACE") or read_dotenv(os.path.join(ROOT, ".env")).get(
        "FABRIC_WORKSPACE") or st.get("workspace")
    if not ws:
        raise SystemExit("no workspace: pass --workspace or set storage.workspace")
    W = f"{ws}.Workspace"
    host = st.get("onelake_host", "onelake.dfs.fabric.microsoft.com")
    fab = Fab(a.execute)

    wheels = sorted(glob.glob(os.path.join(ROOT, "dist", "renewal-*.whl")))
    items_dir = os.path.join(ROOT, "dist", "fabric_items")
    if not wheels or not os.path.isdir(items_dir):
        subprocess.run([sys.executable, os.path.join(ROOT, "scripts", "build_wheel.py")], check=True)
        subprocess.run([sys.executable, os.path.join(ROOT, "scripts", "build_fabric_items.py")], check=True)
        wheels = sorted(glob.glob(os.path.join(ROOT, "dist", "renewal-*.whl")))
    wheel = wheels[-1]

    if a.login_from_env:
        env = {**read_dotenv(os.path.join(ROOT, ".env")), **os.environ}
        missing = [k for k in ("FAB_TENANT_ID", "FAB_CLIENT_ID", "FAB_CLIENT_SECRET") if not env.get(k)]
        if missing:
            raise SystemExit(f"--login-from-env: missing {missing} (set them in .env or the environment)")
        print("[login] fab auth login -u <FAB_CLIENT_ID> -p *** --tenant <FAB_TENANT_ID>")
        if a.execute:   # the secret is passed as an argument to fab only, never printed
            r = subprocess.run(["fab", "auth", "login", "-u", env["FAB_CLIENT_ID"], "-p", env["FAB_CLIENT_SECRET"],
                                "--tenant", env["FAB_TENANT_ID"]])
            if r.returncode:
                raise SystemExit("service principal sign-in failed (see docs/fabric-setup.md, section 2b)")
    if a.execute:
        fab("auth", "status")
    print("\n# 1. lakehouses (schema-enabled)")
    for layer in ("bronze", "silver", "gold"):
        lh = f"{W}/{st['lakehouses'][layer]}.Lakehouse"
        if not fab.exists(lh):
            fab("mkdir", lh, *(["-P", "enableSchemas=true"] if st.get("use_schemas", True) else []))

    print("\n# 2. code: the renewal wheel in Files/code")
    code_lh = st["lakehouses"][a.code_lakehouse]
    code_dir = f"{W}/{code_lh}.Lakehouse/Files/code"
    if not fab.exists(code_dir):
        fab("mkdir", code_dir)
    fab("cp", wheel, f"{code_dir}/{os.path.basename(wheel)}", "-f")
    code_uri = f"abfss://{ws}@{host}/{code_lh}.Lakehouse/Files/code/{os.path.basename(wheel)}"

    config_uri = ""
    if a.upload_config:
        print("\n# 2b. config files in Files/config (fab cp copies one file at a time)")
        base = f"{W}/{code_lh}.Lakehouse/Files/config"
        for d, _, files in os.walk(os.path.join(ROOT, "config")):
            rel = os.path.relpath(d, os.path.join(ROOT, "config"))
            target = base if rel == "." else f"{base}/{rel.replace(os.sep, '/')}"
            if not fab.exists(target):
                fab("mkdir", target)
            for f in sorted(files):
                if f.endswith(".template.yaml"):
                    continue
                fab("cp", os.path.join(d, f), f"{target}/{f}", "-f")
        config_uri = f"abfss://{ws}@{host}/{code_lh}.Lakehouse/Files/config"

    print("\n# 3. notebooks (one workspace folder per task)")
    for folder in sorted(os.listdir(items_dir)):
        parent = W if a.no_folders else f"{W}/{folder}.Folder"
        if not a.no_folders and not fab.exists(parent):
            fab("mkdir", parent)
        for item in sorted(os.listdir(os.path.join(items_dir, folder))):
            fab("import", f"{parent}/{item}", "-i", os.path.join(items_dir, folder, item), "--format", ".ipynb", "-f")

    print(f"\ncode_uri = {code_uri}")
    if config_uri:
        print(f"config_dir = {config_uri}")
    if a.run:
        print("\n# 4. run the whole pipeline (nb_99_run_all) and wait")
        nb = f"{W}/nb_99_run_all.Notebook" if a.no_folders else f"{W}/99_orchestration.Folder/nb_99_run_all.Notebook"
        params = [f"env:string={a.env}", f"code_uri:string={code_uri}", f"workspace:string={ws}"]
        if config_uri:
            params.append(f"config_dir:string={config_uri}")
        fab("job", "run", nb, "-P", ",".join(params))
    if not a.execute:
        print("\nDry run only. Add --execute to apply.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
