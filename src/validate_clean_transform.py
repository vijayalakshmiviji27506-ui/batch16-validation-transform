############################################################
# Script Name: validate_clean_transform.py
#
# Objective:
# Validate daily pharmacy order CSV files before loading them.
# Reject undersized or incomplete files, clean the valid ones
# with pandas, quarantine rows that break the commercial rules,
# calculate gross and net revenue, load stg_clean_pharmacy_orders
# idempotently, archive the processed files and log an exact
# row reconciliation.
#
# Created by : Vijayalakshmi R
# Created Date: 22/12/26
#
# Modified by:
# Modified date:
#
# Comments:
#
############################################################
# Pseudocode:
# START
# Step 1:  Import the required Python libraries.
# Step 2:  Read the settings from config/settings.ini.
# Step 3:  Set up logging to the console and a log file.
# Step 4:  Create the PostgreSQL engine and connect to it.
# Step 5:  Run the SQL file to create the orders table.
# Step 6:  Scan data/incoming for CSV files, check size and
#          header, move failed files to data/rejected.
# Step 7:  Read the passed files, then trim, uppercase,
#          fill rebates, standardize dates, drop duplicates
#          and cast the data types.
# Step 8:  Move rows with bad quantity or rebate to the
#          quarantine CSV with a rejection reason.
# Step 9:  Remove cancelled orders, calculate gross and net
#          amounts, truncate and load the table in one
#          transaction.
# Step 10: Move processed files to data/archive, log the
#          reconciliation summary, close the connection.
#
# END
############################################################
"""Pharmacy Order File Validation, Cleansing & Transformation."""


# ----------------------------------------------------------
# Step 1: Import the required Python libraries
# ----------------------------------------------------------
import configparser                              # reads settings.ini (DB details, paths, validation rules)
import logging                                   # writes messages to console and log file (instead of print)
import shutil                                    # moves files between folders
import sys                                       # used at the end to return an exit code (0 = success, 1 = failure)
from datetime import datetime                    # current date/time for log messages and file names
from pathlib import Path                         # clean file paths that work on Windows, Mac and Linux


import pandas as pd                              # reads CSV files, cleans the data, writes CSV, loads the database
from sqlalchemy import create_engine, text      # create_engine = DB connection; text = raw SQL command
from sqlalchemy.engine import URL                # builds the DB address safely (handles special characters in passwords)


# This file is in src/, so .parent.parent goes up two levels to the project root
BASE_DIR = Path(__file__).resolve().parent.parent


# Full path of the settings file: <project root>/config/settings.ini
CONFIG_FILE = BASE_DIR / "config" / "settings.ini"


# A named logger; we use it to write log messages
logger = logging.getLogger("order_validator")


# Text columns that are trimmed and converted to UPPERCASE
TEXT_COLUMNS = ["order_id", "drug_code", "hcp_name", "territory", "order_status"]


# Column order of the quarantine file
QUARANTINE_COLUMNS = ["order_id", "drug_code", "hcp_name", "territory", "vials_qty", "unit_price_usd",
                      "rebate_pct", "order_date", "order_status", "rejection_reason"]


# Column order of the database table (loaded_at is filled in by the database)
LOAD_COLUMNS = ["order_id", "drug_code", "hcp_name", "territory", "vials_qty", "unit_price_usd",
                "rebate_pct", "gross_amount_usd", "net_amount_usd", "order_date", "order_status"]




# ==========================================================
# PART A: Configuration, Logging & Table Initialization
# (Steps 2 to 5)
# ==========================================================
# ==========================================================
# Step 2: Read the settings
# ==========================================================
def load_config():
    """Read config/settings.ini."""
    # interpolation=None means "%" characters in passwords are read as plain text
    config = configparser.ConfigParser(interpolation=None)


    # config.read() returns an empty list if the file was not found
    if not config.read(CONFIG_FILE, encoding="utf-8"):
        # Stop with a clear message showing the missing path
        raise FileNotFoundError(f"Config file not found: {CONFIG_FILE}")


    # Give the loaded settings back to the caller
    return config




# ==========================================================
# Step 3a: Make sure the working folders exist
# ==========================================================
def ensure_directories(paths):
    """Create archive, rejected, output and logs folders before anything is written."""
    folders = [
        BASE_DIR / paths["archive_dir"],                 # processed files go here
        BASE_DIR / paths["rejected_dir"],                # failed files go here
        (BASE_DIR / paths["quarantine_csv"]).parent,     # output/
        (BASE_DIR / paths["log_file"]).parent,           # logs/
    ]
    for folder in folders:
        # parents/exist_ok make this safe to run every time
        folder.mkdir(parents=True, exist_ok=True)




# ==========================================================
# Step 3: Set up logging
# ==========================================================
def setup_logging(log_file):
    """Send log messages to the console and a timestamped log file."""
    # Create the logs folder if it doesn't exist (no error if it does)
    log_file.parent.mkdir(parents=True, exist_ok=True)


    # Timestamp like 20261222_165400 so each run gets its own log file
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")


    # File name = name from settings.ini + timestamp + .log
    # Example: validation_transform_20261222_165400.log
    log_file = log_file.with_name(f"{log_file.stem}_{stamp}{log_file.suffix}")


    logging.basicConfig(
        level=logging.INFO,                                         # record INFO, WARNING and ERROR messages
        format="%(asctime)s | %(levelname)s | %(message)s",         # line layout: time | level | message
        datefmt="%d/%m/%Y %H:%M:%S",                                # time layout: day/month/year hour:min:sec
        handlers=[logging.FileHandler(log_file, encoding="utf-8"),  # send messages to the log file...
                  logging.StreamHandler()],                         # ...and to the console screen
    )


    # Return the final log file path so main() can mention it
    return log_file




def now():
    """Current date and time as text for the start and end log lines."""
    return datetime.now().strftime("%d/%m/%Y %H:%M:%S")




# ==========================================================
# Step 4: Create the PostgreSQL engine
# ==========================================================
def get_engine(config):
    """Create the SQLAlchemy engine for PostgreSQL."""
    db = config["database"]                  # pick the [database] section of settings.ini


    url = URL.create(
        "postgresql+psycopg2",               # database type + driver
        username=db["user"],                 # DB username
        password=db["password"],             # DB password
        host=db["host"],                     # server location (localhost = your own computer)
        port=db.getint("port"),              # port number; getint turns "5432" into 5432
        database=db["dbname"],               # database name
    )


    # The engine is the object that manages DB connections
    return create_engine(url)




# ==========================================================
# Step 5: Table initialization
# ==========================================================
def init_schema(engine, sql_file):
    """Run the SQL file so the orders table exists."""
    # begin() opens a transaction: all changes are saved together, or undone on error
    with engine.begin() as conn:
        # Read the whole SQL file as text and run it on the database
        conn.exec_driver_sql(sql_file.read_text(encoding="utf-8"))


    # %s is replaced by the file name
    logger.info("Successfully executed SQL script: %s", sql_file.name)




# ==========================================================
# PART B: File-Level Validation Gate
# (Step 6)
# ==========================================================
def safe_move(path, dest_dir):
    """Move a file into dest_dir; add a timestamp to the name if the same name is already there."""
    target = dest_dir / path.name
    if target.exists():                              # shutil.move would fail on a clash, so rename instead
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        target = dest_dir / f"{path.stem}_{stamp}{path.suffix}"
    shutil.move(str(path), str(target))
    return target




def check_file(path, min_size, required_columns):
    """Return None if the file passes the gate, or the reason text if it fails."""
    # Size gate: st_size is the file size in bytes, read without opening the file
    size = path.stat().st_size
    if size < min_size:
        return f"undersized payload ({size} bytes < {min_size} bytes minimum)"


    # Header gate: nrows=0 reads ONLY the column names, not the data rows
    try:
        header = pd.read_csv(path, nrows=0, encoding="utf-8-sig").columns
    except (pd.errors.EmptyDataError, pd.errors.ParserError, UnicodeDecodeError) as err:
        return f"unreadable header ({err})"


    present = [name.strip().lower() for name in header]
    missing = [name for name in required_columns if name not in present]
    if missing:
        return "missing required column(s): " + ", ".join(missing)


    return None                                      # passed both checks




def scan_incoming(incoming_dir, rejected_dir, min_size, required_columns):
    """Check every CSV in incoming; move failures to rejected. Return (passed files, rejected count)."""
    passed, rejected = [], 0


    # glob("*.csv") finds every CSV file; sorted() gives a steady order (oldest date in the name first)
    for path in sorted(incoming_dir.glob("*.csv")):
        reason = check_file(path, min_size, required_columns)
        if reason:
            logger.warning("File failed the gate: %s | Reason: %s", path.name, reason)
            safe_move(path, rejected_dir)
            logger.info("Moved %s to %s", path.name, rejected_dir.name)
            rejected += 1
        else:
            logger.info("File passed the gate: %s", path.name)
            passed.append(path)


    return passed, rejected




# ==========================================================
# PART C: Data Cleansing & Transformation
# (Step 7)
# ==========================================================
def read_files(files, required_columns):
    """Read all passed files into one table (all values kept as text for now)."""
    frames = []
    for path in files:
        # dtype=str keeps everything as text; keep_default_na=False keeps empty cells as "" (not NaN)
        df = pd.read_csv(path, dtype=str, keep_default_na=False, encoding="utf-8-sig").fillna("")
        df.columns = [name.strip().lower() for name in df.columns]
        logger.info("Read %d row(s) from %s", len(df), path.name)
        frames.append(df[required_columns])          # keep only the columns we need, in a fixed order
    return pd.concat(frames, ignore_index=True)




def cleanse(df):
    """Clean the text, rebates, dates and numbers. Return (clean table, duplicate count)."""
    # Text normalization: trim spaces, then UPPERCASE
    for col in TEXT_COLUMNS:
        df[col] = df[col].str.strip().str.upper()


    # Numbers: errors="coerce" turns bad values into NaN instead of crashing
    qty = pd.to_numeric(df["vials_qty"].str.strip(), errors="coerce")
    qty = qty.where(qty % 1 == 0)                    # 5.5 vials is not valid, so it becomes NaN
    price = pd.to_numeric(df["unit_price_usd"].str.strip(), errors="coerce")


    # Rebate: an EMPTY value becomes 0.00; text that is not a number is a bad value
    rebate_text = df["rebate_pct"].str.strip()
    rebate = pd.to_numeric(rebate_text, errors="coerce")
    bad_rebate = rebate.isna() & (rebate_text != "")
    rebate = rebate.fillna(0.0)


    # Dates: try YYYY-MM-DD first, then DD/MM/YYYY for the ones that did not fit
    date_text = df["order_date"].str.strip()
    iso_date = pd.to_datetime(date_text, format="%Y-%m-%d", errors="coerce")
    dmy_date = pd.to_datetime(date_text, format="%d/%m/%Y", errors="coerce")
    order_date = iso_date.fillna(dmy_date)


    # Type casting: float64 for price and rebate; quantity stays float until it is known to be valid
    df["vials_qty"] = qty
    df["unit_price_usd"] = price.astype("float64")
    df["rebate_pct"] = rebate.astype("float64")
    df["order_date"] = order_date.dt.strftime("%Y-%m-%d")    # standard ISO text, e.g. 2026-12-11


    # Flag rows whose values could not be understood (they go to quarantine later)
    df["bad_value"] = (qty.isna() | price.isna() | bad_rebate | order_date.isna()
                       | (df["order_id"] == "") | (df["drug_code"] == ""))


    # Deduplication: keep="last" marks every earlier copy of an order_id as a duplicate
    duplicate_mask = df.duplicated(subset=["order_id"], keep="last") & (df["order_id"] != "")
    duplicates = int(duplicate_mask.sum())
    df = df[~duplicate_mask].reset_index(drop=True)


    return df, duplicates




# ==========================================================
# PART D: Row-Level Quarantine Rules
# (Step 8)
# ==========================================================
def apply_quarantine_rules(df, max_rebate):
    """Split the table into (quarantined rows with a reason, remaining good rows)."""
    reason = pd.Series("", index=df.index)           # an empty reason means "no problem found"


    # Later lines win, so the most serious reason is written last
    reason[(df["rebate_pct"] < 0) | (df["rebate_pct"] > max_rebate)] = "REBATE_OUT_OF_RANGE"
    reason[df["vials_qty"] <= 0] = "INVALID_QTY"
    reason[df["bad_value"]] = "INVALID_VALUE"


    failed = reason != ""
    quarantine = df[failed].copy()
    quarantine["rejection_reason"] = reason[failed]
    quarantine["vials_qty"] = quarantine["vials_qty"].astype("Int64")    # show 8 and -4, not 8.0
    return quarantine[QUARANTINE_COLUMNS], df[~failed].copy()




def write_quarantine(quarantine, csv_file):
    """Write the quarantine file (header only if there are no rows)."""
    csv_file.parent.mkdir(parents=True, exist_ok=True)
    quarantine.to_csv(csv_file, index=False, float_format="%.2f")
    logger.info("Quarantine file written: %s", csv_file.name)




# ==========================================================
# PART E: Metrics, Idempotent Load, Archiving & Reconciliation
# (Steps 9 and 10)
# ==========================================================
def filter_cancelled(df):
    """Remove CANCELLED orders. Return (remaining rows, cancelled count)."""
    cancelled_mask = df["order_status"] == "CANCELLED"
    return df[~cancelled_mask].copy(), int(cancelled_mask.sum())




def calculate_metrics(df):
    """Add gross_amount_usd and net_amount_usd."""
    df = df.copy()
    df["vials_qty"] = df["vials_qty"].astype("int64")                  # safe now: every bad row is gone
    df["gross_amount_usd"] = (df["vials_qty"] * df["unit_price_usd"]).round(2)
    df["net_amount_usd"] = (df["gross_amount_usd"] * (1 - df["rebate_pct"] / 100)).round(2)
    return df




def load_orders(engine, df):
    """Truncate and load the orders table in ONE transaction."""
    out = df[LOAD_COLUMNS].copy()
    out["order_date"] = pd.to_datetime(out["order_date"]).dt.date      # text -> real date for the DATE column


    # ONE transaction: if the insert fails, the truncate is undone too
    with engine.begin() as conn:
        # Empty the table so re-running never creates duplicates
        conn.execute(text("TRUNCATE TABLE stg_clean_pharmacy_orders"))
        # Insert all rows: same transaction connection, append = add to the existing table
        out.to_sql("stg_clean_pharmacy_orders", con=conn, if_exists="append", index=False)
    return len(out)




def reconcile(source, loaded, quarantined, duplicates, cancelled):
    """Log the control-total check. Return True when the numbers balance."""
    total = loaded + quarantined + duplicates + cancelled
    status = "BALANCED" if source == total else "NOT BALANCED"
    message = ("Reconciliation: source_rows (%d) = loaded_rows (%d) + quarantined_rows (%d) "
               "+ duplicate_rows (%d) + cancelled_rows (%d) -> %s")
    if source == total:
        logger.info(message, source, loaded, quarantined, duplicates, cancelled, status)
    else:
        logger.error(message, source, loaded, quarantined, duplicates, cancelled, status)
    return source == total




# ==========================================================
# Main program: runs the steps in order
# ==========================================================
def main():
    # Step 2: Read the settings
    config = load_config()
    paths = config["paths"]                         # the [paths] section
    validation = config["validation"]               # the [validation] section


    # Step 3: Make sure the folders exist, then set up logging
    ensure_directories(paths)
    log_file = setup_logging(BASE_DIR / paths["log_file"])
    script = Path(__file__).name                    # this script's file name for log messages


    # Log start time and the already-completed steps 1-3
    logger.info("%s started at %s", script, now())
    logger.info("Log file: %s", log_file.name)
    logger.info("step_1: Importing the required Python libraries completed.")
    logger.info("step_2: Reading the configuration file completed.")
    logger.info("step_3: Configuring logging completed.")


    engine = None                                   # so "finally" can check if an engine was created
    try:                                            # any unexpected error below jumps to "except"
        # ---- Step 4: connect ----
        logger.info("step_4: Connecting to PostgreSQL started.")
        db = config["database"]
        # Log connection details (password is deliberately NOT logged)
        logger.info("Database: %s on %s:%s as user %s", db["dbname"], db["host"], db["port"], db["user"])
        engine = get_engine(config)
        with engine.connect():                      # test connection; closes automatically
            logger.info("Database connection established.")
        logger.info("step_4 completed successfully.")


        # ---- Step 5: create the table ----
        sql_file = BASE_DIR / paths["sql_init_file"]    # full path of the SQL file
        logger.info("step_5: Executing %s started.", sql_file.name)
        init_schema(engine, sql_file)               # run the SQL to create the table
        logger.info("step_5 completed successfully.")


        # ---- Step 6: file-level validation gate ----
        logger.info("step_6: Scanning incoming files and validating them started.")
        archive_dir = BASE_DIR / paths["archive_dir"]
        required = [name.strip().lower() for name in validation["required_columns"].split(",") if name.strip()]
        files, rejected = scan_incoming(BASE_DIR / paths["incoming_dir"], BASE_DIR / paths["rejected_dir"],
                                        validation.getint("min_file_size_bytes"), required)
        logger.info("Files passed: %d | Files rejected: %d", len(files), rejected)
        logger.info("step_6 completed successfully.")
        if not files:                               # nothing to load: stop, database untouched
            logger.warning("No valid CSV files to process; table left unchanged")
            return 0


        # ---- Step 7: read and cleanse ----
        logger.info("step_7: Reading and cleansing the files started.")
        raw = read_files(files, required)
        source_rows = len(raw)                      # every row read from the passed files
        clean, duplicates = cleanse(raw)
        logger.info("Source rows: %d | Duplicate rows dropped: %d", source_rows, duplicates)
        logger.info("step_7 completed successfully.")


        # ---- Step 8: quarantine rule failures ----
        logger.info("step_8: Applying the quarantine rules started.")
        quarantine, remaining = apply_quarantine_rules(clean, validation.getfloat("max_rebate_pct"))
        write_quarantine(quarantine, BASE_DIR / paths["quarantine_csv"])
        logger.info("Quarantined rows: %d", len(quarantine))
        for reason, count in quarantine["rejection_reason"].value_counts().items():
            logger.info("Quarantine reason %s: %d", reason, count)
        logger.info("step_8 completed successfully.")


        # ---- Step 9: cancelled filter, metrics and load ----
        logger.info("step_9: Calculating revenue and loading stg_clean_pharmacy_orders started.")
        valid, cancelled = filter_cancelled(remaining)
        logger.info("Cancelled orders filtered: %d", cancelled)
        valid = calculate_metrics(valid)
        if valid.empty:                             # no good rows: do not wipe the existing table
            loaded = 0
            logger.warning("No valid rows to load; table left unchanged")
        else:
            loaded = load_orders(engine, valid)
            logger.info("Rows loaded to stg_clean_pharmacy_orders: %d", loaded)
        logger.info("step_9 completed successfully.")


        # ---- Step 10: archive and reconciliation ----
        logger.info("step_10: Archiving files and writing the reconciliation summary started.")
        for path in files:
            safe_move(path, archive_dir)
            logger.info("Archived %s to %s", path.name, archive_dir.name)
        logger.info("Total gross revenue: $%s | Total net revenue: $%s",
                    f"{valid['gross_amount_usd'].sum():,.2f}", f"{valid['net_amount_usd'].sum():,.2f}")
        balanced = reconcile(source_rows, loaded, len(quarantine), duplicates, cancelled)
        logger.info("step_10 completed successfully.")
        return 0 if balanced else 1                 # 0 = success, 1 = the numbers did not balance


    except Exception:                               # catch any unexpected error
        logger.exception("Order file validation failed")    # log message plus full error details
        return 1                                    # 1 = failure


    finally:                                        # always runs, success or failure
        if engine is not None:                      # only if an engine was actually created
            engine.dispose()                        # release all DB connections
            logger.info("Database connection resources released.")
        logger.info("%s completed at %s", script, now())    # log end time




# Runs only when you start this file directly (python validate_clean_transform.py),
# not when another file imports it
if __name__ == "__main__":
    sys.exit(main())                                # pass 0 or 1 to the operating system as exit code
    # End of script
