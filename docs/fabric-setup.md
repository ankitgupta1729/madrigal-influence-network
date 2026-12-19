# Connect to Microsoft Fabric and run the notebooks

This guide takes you from an empty Fabric workspace to all 22 notebooks running against bronze, silver and gold
Delta tables. It uses the **Fabric Data Engineering extension for VS Code**, the **Fabric CLI** (`fab`) and,
optionally, **Claude Code**. It covers both kinds of credentials: your own user account (interactive) and a
service principal (automation / CI).

> Everything here works on the synthetic data in this repository. To run on real data, read
> [Running on real data](#running-on-real-data) at the end.

## 0. What you need

| | Why |
|---|---|
| A Fabric workspace on a Fabric (or trial) capacity, where you are **Admin, Member or Contributor** | Notebooks and Spark need capacity; creating lakehouses and notebooks needs Contributor or more |
| [VS Code](https://code.visualstudio.com/) + the [Jupyter extension](https://marketplace.visualstudio.com/items?itemName=ms-toolsai.jupyter) + the [Fabric Data Engineering extension](https://marketplace.visualstudio.com/items?itemName=SynapseVSCode.synapse) (`SynapseVSCode.synapse`) | Author and run Fabric notebooks from VS Code on the remote Fabric Spark runtime |
| Python 3.10–3.12 and Git | Build the wheel, run the CLI and the local tests |
| [Azure CLI](https://learn.microsoft.com/cli/azure/install-azure-cli) (optional) | Only for `fab auth login --azure-cli` and the notebook toolkit |
| Claude Code (CLI or VS Code extension, optional) | Agent-assisted development (section 6) |

Workspace name: the examples use `Renewal-Dev`. Use a name **without spaces** (it is part of the OneLake paths), or
use the workspace **id** (a GUID, from the browser URL `…/groups/<id>/…`) wherever a workspace is asked for.

## 1. Get the code and install the tools

```bash
git clone https://github.com/ankitgupta1729/madrigal-influence-network.git
```

```bash
cd madrigal-influence-network && python -m venv .venv && source .venv/bin/activate
```

(On Windows: `.venv\Scripts\activate`.)

```bash
pip install -e ".[dev]" ms-fabric-cli
```

Set your workspace name in one place, `config/environments/fabric.yaml`:

```yaml
storage:
  access: path
  workspace: "Renewal-Dev"
```

## 2. Credentials: sign in

You can sign in in two ways. Pick one; you can use both.

### 2a. Your user account (interactive, recommended to start)

* **VS Code:** Command Palette (`Ctrl/Cmd+Shift+P`) → **Fabric Data Engineering: Sign In**. A browser opens; pick your
  work account. Your account name appears in the status bar. If you belong to several tenants, click the account
  name in the status bar to switch tenant.
* **Fabric CLI** (used by the deploy script):

```bash
fab auth login
```

  Choose *Interactive with a web browser*. Check it with:

```bash
fab auth status
```

### 2b. A service principal (automation, CI, scheduled deploys)

1. In the Azure portal, open **Microsoft Entra ID → App registrations → New registration**. Then go to
   **Certificates & secrets → New client secret**. Note the **tenant id**, **client (application) id** and the
   **secret value**.
2. A Fabric admin enables **Admin portal → Tenant settings → Developer settings → "Service principals can use Fabric
   APIs"** for the service principal, or for a security group that contains it.
3. In the workspace: **Manage access → Add people or groups** → the app's name → **Contributor** (or Member).
4. Put the values in a local `.env` file. It is git-ignored; never commit it. The template is `.env.example`:

```bash
cp .env.example .env
```

```dotenv
FAB_TENANT_ID=<tenant id>
FAB_CLIENT_ID=<client id>
FAB_CLIENT_SECRET=<client secret>
FABRIC_WORKSPACE=Renewal-Dev
```

5. Sign in the CLI with it. Either let the deploy script do it (`--login-from-env`, section 3), or run this yourself:

```bash
set -a; source .env; set +a; fab auth login -u "$FAB_CLIENT_ID" -p "$FAB_CLIENT_SECRET" --tenant "$FAB_TENANT_ID"
```

A certificate or a federated token (GitHub Actions OIDC) also works: see `fab auth login -h`. In CI, store the
three values as repository secrets, never in files.

> **Notebook code never sees your credentials.** In Fabric, the notebooks run as the identity that started them
> (you, or the service principal that ran the job) and reach OneLake through Fabric's own token. The repository
> holds no keys.

## 3. Deploy: lakehouses, code and notebooks (one command)

```bash
make deploy-dry
```

This prints every `fab` command the deploy would run and changes nothing. Read it, then apply:

```bash
make deploy
```

`make deploy` runs `python scripts/fabric_deploy.py --execute`, which:

1. Creates three **schema-enabled lakehouses**: `lh_renewal_bronze`, `lh_renewal_silver`, `lh_renewal_gold`
   (`fab mkdir … -P enableSchemas=true`). Existing ones are kept.
2. Builds the **renewal wheel** (the Python package with the config bundled) and uploads it to
   `lh_renewal_bronze/Files/code/` (`fab cp`).
3. Packages the notebooks as Fabric items (`dist/fabric_items/<folder>/<name>.Notebook/` with `.platform` +
   `notebook-content.ipynb`) and imports them into **one workspace folder per task**: `00_platform`, `m2a_funnel`,
   `m3a_hco_flow`, `c2_testing`, `c4_partnerships`, `c3_placement`, `99_orchestration`
   (`fab import … --format .ipynb -f`). Re-running overwrites them.
4. Prints the **`code_uri`** to pass to the notebooks, for example:
   `abfss://Renewal-Dev@onelake.dfs.fabric.microsoft.com/lh_renewal_bronze.Lakehouse/Files/code/renewal-1.0.0-py3-none-any.whl`

With a service principal: `python scripts/fabric_deploy.py --execute --login-from-env`.
Other workspace: add `--workspace <name or id>`. Flat layout without folders: `--no-folders`.

**Prefer clicking?** In the Fabric portal: create the three lakehouses (keep *Lakehouse schemas* ticked). Upload
`dist/renewal-*.whl` to `lh_renewal_bronze` → Files → `code`. Then **Workspace → Import → Notebook → From this
computer** for each `.ipynb` under `notebooks/`.

### Alternative: install the package in a Fabric Environment

Instead of `code_uri`, create a Fabric **Environment** → *Custom libraries* → upload `dist/renewal-*.whl` → Publish,
and attach it to the notebooks (or set it as the workspace default). Then leave `code_uri` empty. This is the better
choice for production schedules. `code_uri` is the quickest for development, because it needs no environment publish.

Optional: for Leiden communities (instead of the Louvain fallback), add `python-igraph` and `leidenalg` from PyPI
to the Environment. Outputs record the method used in `community_method`.

## 4. Run the notebooks from VS Code (Fabric Data Engineering extension)

1. Activity bar → **Fabric Data Engineering** → **Select Workspace** → `Renewal-Dev`.
2. Command Palette → **Fabric Data Engineering: Set Local Work Folder** → choose a folder (for example
   `~/fabric-work`). This is where downloaded notebooks live.
3. In the side bar's notebook list, hover over `nb_99_run_all` → **Download**, then **Open Notebook Folder**.
4. Open the notebook and pick the kernel **Microsoft Fabric Runtime** (top right → *Select Kernel*). Cells run on the
   remote Fabric Spark compute; Runtime 1.3 has no local conda environment.
5. In the **parameters** cell set:

```python
env = "fabric"
code_uri = "abfss://Renewal-Dev@onelake.dfs.fabric.microsoft.com/lh_renewal_bronze.Lakehouse/Files/code/renewal-1.0.0-py3-none-any.whl"
```

   Leave the rest empty. **Run All.** The orchestrator runs all 21 step notebooks with
   `notebookutils.notebook.runMultiple`, in dependency order, 4 at a time (`config/orchestration.yaml`).
6. To run a single task, open its notebook (for example `c4_partnerships/c4_02_subnetwork_hubs`), set the same two
   parameters and run it. Its inputs must already exist. To run one task in the orchestrator, set `only = "c4"`.
7. After editing a notebook locally, hover over it → **Publish** to push the change to the workspace. Use
   **Update Notebook** to pull the workspace version (conflicts open in a diff editor).

**Where the outputs land:**

| Layer | Lakehouse | Tables (schema `dbo`) |
|---|---|---|
| bronze | `lh_renewal_bronze` | raw synthetic inputs: `claims`, `hcp_demographics`, `hco_reference`, `patients`, `velacur_device_tests`, `areas`, `area_plan_lives`, `market_access_plan_rules`, `site_operations` |
| silver | `lh_renewal_silver` | typed, de-duplicated tables + internal patient-level work tables (`m2a_episodes`, `c4_visits`, …) + `dq_issues` |
| gold | `lh_renewal_gold` | every task output (`m2a_*`, `m3a_*`, `c2_*`, `c4_*`, `c3_*`, `phase1_*`) + `ops_run_log`, `ops_run_checks` |

Browse them in VS Code (Fabric Data Engineering side bar → Lakehouses → Tables, *Preview*) or in the portal. Query
from any notebook:

```python
spark.read.load("abfss://Renewal-Dev@onelake.dfs.fabric.microsoft.com/lh_renewal_gold.Lakehouse/Tables/dbo/c4_partner_hubs").show()
```

Check the run:

```python
spark.read.load("abfss://Renewal-Dev@onelake.dfs.fabric.microsoft.com/lh_renewal_gold.Lakehouse/Tables/dbo/ops_run_log").orderBy("ended_at").show()
```

## 5. Run from the command line (no VS Code)

```bash
python scripts/fabric_deploy.py --execute --run
```

This deploys, then runs `nb_99_run_all` as a Fabric job and waits for it
(`fab job run … -P env:string=fabric,code_uri:string=…`). You can also run one notebook as a job:

```bash
fab job run "Renewal-Dev.Workspace/c4_partnerships.Folder/c4_03_gaps_candidates.Notebook" -P env:string=fabric,code_uri:string=<code_uri>
```

To schedule it, use a Fabric **Data pipeline** with a *Notebook* activity on `nb_99_run_all` (with the same base
parameters), or `fab job run-sch`.

## 6. Develop with Claude Code

There are two supported ways. Both keep the Spark compute in Fabric.

**a) Claude Code VS Code extension + the Fabric extension (cell-level help in a notebook).**
Install and sign in to the Claude Code extension. Then Command Palette → run the Fabric Data Engineering command that
**enables the Claude Code integration**. Open a Fabric notebook through the Fabric extension, select a cell, and ask
Claude Code, for example: *"Add a cell that reads gold.c4_partner_hubs for this workspace and plots in_strength
for the top 10 hubs."* The integration passes the notebook, cell, runtime and attached-lakehouse metadata through a
local MCP server. It never sends credentials, it edits one selected cell per request, and it never runs code by
itself: you review and run it.

**b) Claude Code CLI + the Fabric notebook toolkit (run and debug in a live Fabric session).**

```bash
pip install fabric-notebook-toolkit ms-fabric-cli
```

```bash
az login && fab auth login
```

Use the **same account and tenant** in both. Then check the identity:

```bash
fntk discover whoami --json
```

```bash
fntk init --agent claude
```

`fntk init` installs the notebook workflow skill for Claude Code in this project. Start `claude` in the repository
and ask, for example: *"Using fntk, find workspace Renewal-Dev and notebook c4_03_gaps_candidates, start a session, run
it with env=fabric and my code_uri, and show me the failed checks if any."* Useful direct commands:

```bash
fntk discover list-workspaces --json
```

```bash
fntk notebook start-session --workspace-id <workspace-id> --artifact-id <notebook-id> --json
```

```bash
fntk code run --workspace-id <workspace-id> --artifact-id <notebook-id> --code "print(spark.version)" --json
```

`CLAUDE.md` at the repository root tells Claude Code how this project is laid out, its rules (config instead of
hard-coded values, no patient columns in gold, synthetic data only) and the commands to test changes.

## 7. Change settings without changing code

* Thresholds, weights, windows: `config/tasks/<task>.yaml`. Code lists and mappings: `config/reference/*.csv`.
  Storage names: `config/environments/fabric.yaml`. See [configuration](configuration.md).
* After editing, either rebuild and redeploy the wheel (`make deploy`; the config is bundled), **or** upload the
  config folder and point the notebooks at it, with no rebuild:

```bash
python scripts/fabric_deploy.py --execute --upload-config
```

  Then set the parameter `config_dir = "abfss://Renewal-Dev@onelake.dfs.fabric.microsoft.com/lh_renewal_bronze.Lakehouse/Files/config"`.
* One-off experiment: `overrides_json = '{"tasks": {"c4": {"alpha": 0.01}}}'` in the parameters cell. It is recorded
  in the run summary.

## 8. Troubleshooting

| Symptom | Fix |
|---|---|
| `ModuleNotFoundError: renewal` | `code_uri` is empty or wrong, and no Environment holds the wheel. Copy the `code_uri` that `make deploy` printed. |
| `Operation failed: Forbidden` / 403 on `abfss://` | Your identity (or the service principal) lacks access to the workspace, or the workspace name is wrong. Use the workspace id instead of the name. |
| `fab: command not found` | Activate the virtual environment where `ms-fabric-cli` is installed. |
| `fab auth login -u …` fails with *unauthorized client* | The tenant switch "Service principals can use Fabric APIs" is off, or the service principal is not in the allowed group, or not a workspace member. |
| Kernel list has no *Microsoft Fabric Runtime* | Sign in to the Fabric extension, select the workspace, and reopen the notebook from the extension's local work folder. |
| `RuntimeError: … check(s) failed` | A data-quality check failed on purpose. Read `gold.ops_run_checks` for this `run_id`; the notebook output shows the failing check and its detail. |
| Leiden warning "using Louvain" | Install `python-igraph` + `leidenalg` in the Fabric Environment (optional). |

## Running on real data

1. Copy `config/environments/fabric_production.template.yaml` to `fabric_production.yaml`, keep it **out of public
   repositories**, and fill in the workspace, lakehouses and the `sources` map (physical table and column names for
   each bronze input).
2. Set `input.mode: source` (the template does). The synthetic generator is then skipped, and silver reads your tables.
3. `phase1.source: existing` reads the phase-1 network tables instead of building a stand-in.
4. Run with `env = "fabric_production"` and `config_dir` pointing at the uploaded config folder.
