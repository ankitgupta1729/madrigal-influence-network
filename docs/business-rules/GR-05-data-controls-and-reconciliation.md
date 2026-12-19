# GR-05 · Data controls: stamps, reconciliation and run logs

| | |
|---|---|
| Code | `renewal.runtime.Runtime.stamp / finish`, `renewal.utils.Checks`, reconciliation tables |
| Tables | every output (stamp columns), `gold.*_reconciliation`, `silver.dq_issues`, `gold.ops_run_log`, `gold.ops_run_checks` |

## What

1. **Stamps.** Every table written gets `as_of_date` (the snapshot), `run_id` (one id for a whole orchestrated run)
   and `code_list_version` ([BR-01](BR-01-patient-stages.md)).
2. **Reconciliation.** Every step that drops rows counts them: rows read = rows kept + rows dropped, with a reason
   for each drop (`silver.dq_issues`, `gold.m2a_reconciliation`, `gold.m3a_mapping_reconciliation`,
   `gold.c4_visit_reconciliation`).
3. **Checks and run log.** Each notebook records named checks (PASS / FAIL with detail) in `gold.ops_run_checks` and
   one row in `gold.ops_run_log` (status, timings, row counts written, summary). A failed check stops the run
   (`run.fail_on_check_failure`) after the check table is written, so the failure is always visible.
4. **Idempotent writes.** Each step overwrites its outputs. Re-running a step with the same inputs gives the same
   tables. Only the two ops tables are appended.

## Why

* SOW 3 asks for reproducible, auditable outputs. With the stamps, any number in a report can be traced to the
  snapshot, the code-list version and the exact run that produced it.
* Silent row loss is the most common data bug. Reconciliation turns it into a failing check.
* Overwrite instead of append means a re-run after a fix never duplicates rows, which is what makes retries safe in a
  Fabric pipeline.
* `data_end` (last complete claims month) is separate from `as_of_date`. Claims arrive late, so follow-up windows
  must end on complete data, or conversion is under-stated.

## How

`rt.write(df, "gold.x")` adds the stamps. `rt.checks.add(name, ok, detail, hard=...)` records a check. `rt.finish()`
writes the run log and raises if a check failed.
