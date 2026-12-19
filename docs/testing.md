# Testing

| Layer | Command | What it proves | Time |
|---|---|---|---|
| Unit | `make test-unit` | Every statistic and graph function against SciPy / lifelines / networkx / rapidfuzz; BR-05 vectorised = reference on random doctors and every boundary; handbook worked examples (KM, PageRank, disparity, greedy coverage, shrinkage); config validation rejects bad values; notebook specs match the tables; suppression; patient-column guard | ~1 min |
| Spark integration | `make test-spark` | The whole DAG on local Spark + Delta: every step SUCCEEDED, every recorded check PASS, gold tables equal the expected reference outputs (`tests/expected/`), no published table holds a patient column, reconciliations add up | ~5 min |
| Notebooks | `make test-notebooks` | Every generated notebook runs end to end with papermill (parameters → bootstrap → run → checks → finish); the orchestrator notebook runs the DAG; the wheel loads with zip-import through `code_uri` | ~12 min |
| Static | `make lint` | ruff; notebooks are up to date with their specs | seconds |

CI (`.github/workflows/ci.yml`) runs lint, unit and Spark integration tests on every push and pull request, and the
notebook tests on `main` and on manual dispatch.

## Expected outputs

`tests/expected/` holds the gold tables of the reference run (synthetic seed 20261217). The integration test
compares every column (numbers with a relative tolerance of 1e-6). The reference was cross-checked against an
independent pandas implementation of every task, written first. The two agree on every table, except where the
production version deliberately differs:

* M3a rank stability uses a Poisson bootstrap (scales without re-joining patients). The older version resampled
  patients.
* The flow matrix is stored long (`from_hco, to_hco, patients`) instead of wide.
* Tie-breaking of exactly equal PageRank values is by NPI, so ranks are reproducible across machines.

To accept an intentional change in outputs: `make run export`, then copy `outputs/gold/*.csv` to `tests/expected/`,
and explain the change in the pull request.
