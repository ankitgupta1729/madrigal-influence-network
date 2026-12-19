# Common tasks. Run `make help`. Every target is a thin wrapper around a script in scripts/ (works without make too).
PY ?= python
export PYTHONPATH := $(CURDIR)/src

.PHONY: help install data run notebooks notebooks-check run-notebooks run-orchestrator export test test-unit \
        test-spark test-notebooks lint wheel items deploy-dry deploy deploy-run clean

help:              ## list the targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-18s %s\n", $$1, $$2}'

install:           ## editable install with every extra (local Spark + Delta, Leiden, tests)
	$(PY) -m pip install -e ".[local,leiden,dev]"

data:              ## regenerate the synthetic input CSVs in data/synthetic (same seed -> same files)
	$(PY) -m renewal.synthetic.world data/synthetic

run:               ## run the whole DAG in one process on local Delta tables (.lakehouse/)
	$(PY) scripts/run_pipeline.py

notebooks:         ## regenerate notebooks/ from config/orchestration.yaml + notebooks/notebook_specs.yaml
	$(PY) scripts/generate_notebooks.py

notebooks-check:   ## fail if a committed notebook is out of date
	$(PY) scripts/generate_notebooks.py --check

run-notebooks:     ## execute every real notebook locally with papermill (copies in .runs/)
	$(PY) scripts/run_local_notebooks.py

run-orchestrator:  ## execute notebooks/99_orchestration/nb_99_run_all locally
	$(PY) scripts/run_local_notebooks.py --orchestrator

export:            ## export every gold table to outputs/gold/*.csv
	$(PY) scripts/export_tables.py --out outputs/gold

test-unit:         ## fast tests (no Spark)
	$(PY) -m pytest -m "not spark and not notebooks" -q

test-spark:        ## full pipeline on local Spark + Delta, compared with expected results
	$(PY) -m pytest -m spark -q

test-notebooks:    ## execute the generated notebooks with papermill
	$(PY) -m pytest -m notebooks -q

test: test-unit test-spark ## unit + Spark integration tests

lint:              ## ruff + notebook freshness
	$(PY) -m ruff check src scripts tests
	$(PY) scripts/generate_notebooks.py --check

wheel:             ## build dist/renewal-*.whl with the config bundled
	$(PY) scripts/build_wheel.py

items:             ## package notebooks as Fabric items in dist/fabric_items
	$(PY) scripts/build_fabric_items.py

deploy-dry: wheel items ## print the fab commands a deploy would run (changes nothing)
	$(PY) scripts/fabric_deploy.py

deploy: wheel items ## create lakehouses, upload the wheel, import notebooks (needs `fab auth login`)
	$(PY) scripts/fabric_deploy.py --execute

deploy-run: wheel items ## deploy, then run nb_99_run_all as a Fabric job
	$(PY) scripts/fabric_deploy.py --execute --run

clean:             ## remove local lakehouse, runs and build output
	rm -rf .lakehouse .runs dist build spark-warehouse metastore_db derby.log .pytest_cache
