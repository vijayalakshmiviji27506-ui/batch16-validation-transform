# Pharmacy Order File Validation, Cleansing and Transformation

Validates daily pharmacy order CSV files, cleans the valid ones with pandas, quarantines rows that break business rules, loads the rest into PostgreSQL and archives the processed files.

## Setup
1. Copy `config/settings.example.ini` to `config/settings.ini` and set the database password.
2. Install packages: `pip install -r requirements.txt`

## Run
    python src/validate_clean_transform.py

## How it works
- File gate: files under 50 bytes or missing required columns go to `data/rejected/`.
- Cleansing: trim, uppercase, fill missing rebates with 0, standardize dates, drop duplicate order IDs (keep the last).
- Quarantine: quantity <= 0 or rebate outside 0 to 25 goes to `output/quarantined_orders.csv` with a reason.
- Cancelled orders are filtered out; the rest get gross and net amounts and are loaded into `stg_clean_pharmacy_orders`.
- Processed files move to `data/archive/`.

## Expected result
7 source rows = 3 loaded + 2 quarantined + 1 duplicate + 1 cancelled.

## Re-running
Files move out of `data/incoming/` after a run. To run again, copy them back from `data/archive/` and `data/rejected/`. The table is truncated before each load, so there are no duplicates.
