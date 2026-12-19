# DAGs for Budget Reconciliation

## Purpose

- Execute Budget Reconciliation DAGs using **predefined runtime configurations**

- Resolve **execution time window** indirectly via `main.py` instead of `--input_month` via argparse

- Designed primarily for **production deployment** on Cloud Run

- Automatically load **required secrets** from Google Secret Manager

- Dispatch execution to the **DAG orchestrator** without exposing manual entrypoints

---

## Execution

### Runtime Contract

- The following environment variables `COMPANY`, `PROJECT`, `DEPARTMENT`, `ACCOUNT` and `MODE` must be provided

- The DAGS execution time logic is controlled externally by `main.py` with predefined runtime modes `thismonth` and `lastmonth` in `Asia/Ho_Chi_Minh` timezone

- The resolved month is converted to `worksheet_name` in `m{MM}{YYYY}` format

- The resolved execution context is then passed to `dags_budget_reconcile`

- The DAG extracts with up to 3 attempt(s) for retryable errors, then transforms, loads and runs dbt with `tag:mart,tag:recon`

---

### Secret Management

- `main.py` initializes Google Secret Manager client to resolve required secrets

- `main.py` retrieves `spreadsheet_id` from `{COMPANY}_secret_{DEPARTMENT}_budget_account_id_{ACCOUNT}`

- `spreadsheet_id` is never printed in logs or error messages, only `worksheet_name` is logged

- `main.py` retrieves secrets from `projects/{PROJECT}/secrets/{SECRET_NAME}/versions/latest`

---

### Production Deployment

- This runtime is intended to run inside `Cloud Run` and triggered by `Cloud Scheduler`

- This runtime is technically possible for local execution but not recommended

- For manual historical reprocessing, use the `Backfill` module instead

- Run DAGs for specific `MODE` using CLI
```bash
$env:PROJECT="your-gcp-project"
$env:COMPANY="your-company-in-short"
$env:DEPARTMENT="your-department"
$env:ACCOUNT="your-account"
$env:MODE="your-time-window"

python main.py
```