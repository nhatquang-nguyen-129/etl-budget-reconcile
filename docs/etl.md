# ETL for Budget Reconciliation

## Purpose

- **Extract** Budget Allocation data from `Google Spreadsheets`

- **Transform** raw spreadsheet records into `normalized analytical schema`

- **Load** transformed data into `Google BigQuery` using idempotent `UPSERT` strategy

---

## Extract

- The extractor retrieves Budget Allocation data from Google Spreadsheets using `Application Default Credentials` which are a user login in local environment and the Cloud Run service account in cloud environment

- The extractor uses google.auth.default() with scope `https://www.googleapis.com/auth/spreadsheets.readonly`

- The extractor opens spreadsheet using `open_by_key(spreadsheet_id)`

- The extractor accesses worksheet using `worksheet(worksheet_name)` where `worksheet_name` is `m{MM}{YYYY}` of the requested month

- The extractor extracts data using `get_all_values()` which returns formatted cell values as strings

- The extractor uses the first row as headers, removes empty rows, pads short rows and trims white space in every cell

- The extractor converts records into `pandas.DataFrame` with string columns

- The extractor classifies errors into retryable errors which are marked as `error.retryable = True`

- The extractor classifies errors into non-retryable errors which are marked as `error.retryable = False`

---

## Transform

- The transformer validates required columns and raises `ValueError` if any required column is missing

- The transformer accepts only plain integers (`5000000`) or integers grouped by `,` or `.` in blocks of 3 digits (`5,000,000`, `5.000.000`), then removes the separators

- The transformer raises `ValueError` if a numeric cell mixes `,` and `.`, contains non-numeric characters, has a decimal part (`1.5`, `1000000.50`) or misplaced separators (`12,34,567`)

- The transformer normalizes numeric columns by filling empty cells with `0`

- The transformer normalizes numeric columns by converting to `nullable Int64` without rounding

- The transformer receives `worksheet_name` (`m{MM}{YYYY}`) together with the DataFrame and raises `ValueError` if it is in another format

- The transformer raises `ValueError` if `month` is not in `YYYY-MM` format or does not match the month of `worksheet_name`, then derives `year` from `month`

- The transformer raises `ValueError` if `start_date` or `end_date` is outside the month of `worksheet_name`

- The transformer parses `start_date` and `end_date` with the fixed format `YYYY-MM-DD` and raises `ValueError` if a cell is empty, uses another format or is not a real date (`2026-02-30`)

- The transformer raises `ValueError` if `end_date` is earlier than `start_date`

- The transformer computes `actual_budget` from `initial_budget`, `adjusted_budget` and `additional_budget`

- The transformer computes various grouped budget columns based on `budget_group`

- The transformer calculates `total_effective_time` which is the difference between `start_date` and `end_date`

- The transformer calculates `total_passed_time` which is the difference between current date in `Asia/Ho_Chi_Minh` timezone and `start_date`

---

## Load

- The loader uses `mode="upsert"` and `keys=["month"]` to delete existing records

- The loader uses primary key(s) defined in `keys=[...]` to overwrite existing matching records

- The loader delegates execution to `InternalGoogleBigqueryLoader` for standardized BigQuery operations

- The loader uses keys=["month"] to replace budget allocation records at monthly granularity

- The loader writes each month into its own table suffixed with `worksheet_name`

- The loader applies table clustering on `cluster=["month"]` to improve query performance
