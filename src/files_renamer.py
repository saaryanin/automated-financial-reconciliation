"""
Copyright 2026 Saar Yanin
Licensed under the Apache License 2.0 with Commons Clause
See LICENSE for details.

Script: files_renamer.py
Description: This script scans the incoming raw files directory for processor and CRM files, identifies processors using regex patterns, extracts dates either from filenames or by inspecting file contents, renames files to a standardized format (e.g., processor_date.extension), and moves or copies them to appropriate regulation-specific directories (ROW or UK) for CRM or processors. It ensures CRM files are duplicated to both regulations, handles pre-renamed files, and allows for forced date overrides.

Key Features:
- Uses processor-specific regex patterns to match filenames, extract dates either from filenames or by inspecting file contents, transaction types (deposits/withdrawals), and identify processors like paypal, safecharge, barclays, barclaycard, and **new TrustPayments format**.
- New TrustPayments support: completely replaced old "searchresults..." pattern with `processed-transactions-report-YYYYMMDDT...-UUID` (date extracted directly from filename – no old format kept).
- Fallback date extraction: If date not in filename, loads file with pandas and finds the maximum date from processor-specific columns.
- Regulation determination: Classifies as UK for specific processors (barclays, barclaycard, safechargeuk), defaulting to ROW; uses categorize_regulation for site-based logic.
- File handling: Copies CRM files to both ROW and UK directories (temp/ROW and temp/UK structure), moves processor files to the determined regulation directory, and removes originals only after successful operations.
- Supports already-renamed files by checking destination existence, skips duplicates, and logs all renames, moves, and errors.
- Forced date override: Allows specifying a date to use for renaming when automatic extraction fails or for testing.
- Edge cases: Handles multiple date formats in content, skips non-matching files, manages file extensions (xlsx, xls, csv), and warns on extraction failures.

Dependencies:
- re (for regex pattern matching in filenames and content)
- pathlib (for path manipulation and file existence checks)
- datetime (for date parsing and formatting)
- shutil (for file copying and moving)
- pandas (for loading and inspecting file contents for date extraction)
- logging (for detailed logging of actions and errors)
- src.config (for RAW_ATTACHED_FILES directory and setup_dirs_for_reg function)
"""
import re
from pathlib import Path
from datetime import datetime
from shutil import move, copyfile
import pandas as pd
import logging
from src.config import RAW_ATTACHED_FILES, setup_dirs_for_reg

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# Directory for incoming raw files
INCOMING_DIR = RAW_ATTACHED_FILES
logging.info(f"Scanning directory: {INCOMING_DIR}")

# Processor patterns dictionary (formatted for readability)
PROCESSOR_PATTERNS = {
    "safecharge": {
        "pattern": r"126728__transaction-search_[0-9]+_[a-z0-9]+(?i:\.csv|\.xlsx|\.xls)",
        "date_format": None,
        "type_group": None,
        "date_column": "Date",
        "header_row": 11
    },
    "safechargeuk": {
        "pattern": r"149858__transaction-search_[0-9]+_[a-z0-9]+(?i:\.csv|\.xlsx|\.xls)",
        "date_format": None,
        "type_group": None,
        "date_column": "Date",
        "header_row": 11
    },
    "barclays": {
        "pattern": r"(?i)transactionreport\d{8}( ?\(\d+\))?\.(csv|xlsx|xls)",
        "date_format": None,
        "type_group": None,
        "date_column": "Date",
        "header_row": 0
    },
    "barclaycard": {
        "pattern": r"(?i)barclaycard.*(?i:\.csv|\.xlsx|\.xls)",
        "date_format": None,
        "type_group": None,
        "date_column": "Transaction Date",
        "header_row": 0
    },
    "xbo": {
        "pattern": r"(?i)transactions report \[\d{2}\s*[̸/]\s*\d{2}\s*[̸/]\s*\d{4}\s*[‒-]\s*(\d{2}\s*[̸/]\s*\d{2}\s*[̸/]\s*\d{4})\]\s*(?:\(\d+\))?(?i:\.csv|\.xlsx|\.xls)",
        "date_format": None,
        "date_group": 1,
        "type_group": None,
        "date_column": "processing_date",
        "header_row": 0
    },
    "bitpay": {
        "pattern": r"(?i)bitpay-export-[a-zA-Z]{3}-\d{1,2}-\d{1,2}-\d{4}-_to_(\d{1,2}-\d{1,2}-\d{4})(?:\s*\(\d+\))?(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%m-%d-%Y",
        "date_group": 1,
        "type_group": None,
        "date_column": "date",
        "header_row": 0
    },
    "ezeebill": {
        "pattern": r"daily_transaction_report_\d{4}-\d{2}-\d{2}_to_(\d{4}-\d{2}-\d{2})(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%Y-%m-%d",
        "type_group": None,
        "date_column": None,
        "header_row": 17
    },
    "paypal": {
        "pattern": r"(?:download|Download)(?:\s*-\s*(\d{4}-\d{2}-\d{2})[Tt]\d{6}\.\d{3})?(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%Y-%m-%d",
        "date_group": 1,
        "type_group": None,
        "date_column": "Date",
        # PayPal's in-file "Date" column is DD/MM/YYYY (e.g. 18/11/2026), unlike the YYYY-MM-DD date
        # in "Download-2026-11-18T....csv" filenames. Used when the file is plain "Download.CSV".
        "content_date_format": "%d/%m/%Y",
        "header_row": 0
    },
    "zotapay": {
        "pattern": r"export(\s*\(\d+\))?(?i:\.csv|\.xlsx|\.xls)",
        "date_format": None,
        "type_group": None,
        "date_column": "Ended At",
        "header_row": 1
    },
    "paymentasia": {
        "pattern": r"export_(transactions|payouts)_\d+(?i:\.csv|\.xlsx|\.xls)",
        "date_format": None,
        "type_group": 1,
        "date_column": "Completed Time",
        "header_row": 0
    },
    "powercash": {
        "pattern": r"(report-[a-zA-Z0-9]+|transactionlog(\s*\(\d+\))?)(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%d.%m.%Y",
        "type_group": None,
        "date_column": "Date",
        "header_row": 0
    },
    # === NEW TRUSTPAYMENTS PATTERN (old "searchresults..." completely removed) ===
    "trustpayments": {
        "pattern": r"(?i)processed-transactions-report-(\d{8})T\d{6}-[0-9a-f-]+(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%Y%m%d",
        "date_group": 1,
        "type_group": None,
        "date_column": None,
        "header_row": None
    },
    "skrill": {
        "pattern": r"transactions_\d+(?i:\.csv|\.xlsx|\.xls)",
        "date_format": None,
        "type_group": None,
        "date_column": "Time (CET)",
        "header_row": 0
    },
    "neteller": {
        "pattern": r"transactions_\d+(?i:\.csv|\.xlsx|\.xls)",
        "date_format": None,
        "type_group": None,
        "date_column": "Time (UTC)",
        "header_row": 0
    },
    "shift4": {
        "pattern": r"(?i)processingactivity_[0-9]{4}-[0-9]{2}-[0-9]{2}t[0-9]{2}-[0-9]{2}-[0-9]{2}-[0-9]+(?i:\.csv|\.xlsx|\.xls)",
        "date_format": None,
        "type_group": None,
        "date_column": "Transaction Date",
        "header_row": 0
    },
    "payok": {
        # Raw PAYOK export is downloaded as "Transaction Order.xlsx" (or "Transaction Order (1).xlsx").
        "pattern": r"(?i)transaction order(?:\s*\(\d+\))?(?i:\.csv|\.xlsx|\.xls)",
        "date_format": None,
        "type_group": None,
        # "Request Time" is filled for every row ("Complete time" is empty for unpaid orders)
        "date_column": "Request Time",
        # In-file dates are DD-MM-YYYY HH:MM:SS (e.g. 12-11-2026 16:41:55) - must not be parsed as MM-DD
        "content_date_format": "%d-%m-%Y %H:%M:%S",
        # Columns that must exist in the file to confirm it really is a PAYOK export
        "required_columns": ["PAYOK Order ID", "Merchant ID", "Merchant Order ID", "Request Time", "Order Status"],
        "header_row": 0
    },
    "sinterio": {
        # S-interio export: transactions_<start YYYYMMDDHHMM>_<end YYYYMMDDHHMM>.xlsx
        # (e.g. transactions_202611120000_202611122359.xlsx). The date is taken from the END of the range.
        # Two 12-digit groups, so it never collides with skrill/neteller "transactions_<digits>.csv".
        "pattern": r"(?i)transactions_\d{12}_(\d{8})\d{4}(?:\s*\(\d+\))?(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%Y%m%d",
        "date_group": 1,
        "type_group": None,
        "date_column": "Transaction Date",
        # Columns that must exist in the file to confirm it really is an S-interio export
        "required_columns": ["Payment Public ID", "Merchant Order ID", "MID", "Transaction Date",
                             "Type", "Status", "Payer Return URL"],
        "header_row": 0
    },
    "crm": {
        "pattern": r"(?i)crm_(\d{4}-\d{2}-\d{2})(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%Y-%m-%d",
        "is_renamed": True,
        "type_group": None,
        "date_column": None,
        "header_row": None,
        "dest_dir": None
    }
}

# Add renamed patterns (unchanged – trustpayments_renamed stays for already-renamed files)
PROCESSOR_PATTERNS.update({
    "bitpay_renamed": {
        "pattern": r"bitpay_(\d{4}-\d{2}-\d{2})(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%Y-%m-%d",
        "is_renamed": True,
        "processor": "bitpay",
        "type_group": None,
        "date_column": None,
        "header_row": None,
        "dest_dir": None
    },
    "ezeebill_renamed": {
        "pattern": r"ezeebill_(\d{4}-\d{2}-\d{2})(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%Y-%m-%d",
        "is_renamed": True,
        "processor": "ezeebill",
        "type_group": None,
        "date_column": None,
        "header_row": None,
        "dest_dir": None
    },
    "neteller_renamed": {
        "pattern": r"neteller_(\d{4}-\d{2}-\d{2})(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%Y-%m-%d",
        "is_renamed": True,
        "processor": "neteller",
        "type_group": None,
        "date_column": None,
        "header_row": None,
        "dest_dir": None
    },
    "paypal_renamed": {
        "pattern": r"paypal_(\d{4}-\d{2}-\d{2})(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%Y-%m-%d",
        "is_renamed": True,
        "processor": "paypal",
        "type_group": None,
        "date_column": None,
        "header_row": None,
        "dest_dir": None
    },
    "paymentasia_renamed": {
        "pattern": r"paymentasia_(deposits|withdrawals)_(\d{4}-\d{2}-\d{2})(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%Y-%m-%d",
        "is_renamed": True,
        "processor": "paymentasia",
        "type_group": 1,
        "date_column": None,
        "header_row": None,
        "dest_dir": None
    },
    "powercash_renamed": {
        "pattern": r"powercash_(\d{4}-\d{2}-\d{2})(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%Y-%m-%d",
        "is_renamed": True,
        "processor": "powercash",
        "type_group": None,
        "date_column": None,
        "header_row": None,
        "dest_dir": None
    },
    "safecharge_renamed": {
        "pattern": r"safecharge_(\d{4}-\d{2}-\d{2})(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%Y-%m-%d",
        "is_renamed": True,
        "processor": "safecharge",
        "type_group": None,
        "date_column": None,
        "header_row": None,
        "dest_dir": None
    },
    "safechargeuk_renamed": {
        "pattern": r"safechargeuk_(\d{4}-\d{2}-\d{2})(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%Y-%m-%d",
        "is_renamed": True,
        "processor": "safechargeuk",
        "type_group": None,
        "date_column": None,
        "header_row": None,
        "dest_dir": None
    },
    "shift4_renamed": {
        "pattern": r"shift4_(\d{4}-\d{2}-\d{2})(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%Y-%m-%d",
        "is_renamed": True,
        "processor": "shift4",
        "type_group": None,
        "date_column": None,
        "header_row": None,
        "dest_dir": None
    },
    "skrill_renamed": {
        "pattern": r"skrill_(\d{4}-\d{2}-\d{2})(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%Y-%m-%d",
        "is_renamed": True,
        "processor": "skrill",
        "type_group": None,
        "date_column": None,
        "header_row": None,
        "dest_dir": None
    },
    "trustpayments_renamed": {
        "pattern": r"trustpayments_(\d{4}-\d{2}-\d{2})(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%Y-%m-%d",
        "is_renamed": True,
        "processor": "trustpayments",
        "type_group": None,
        "date_column": None,
        "header_row": None,
        "dest_dir": None
    },
    "zotapay_renamed": {
        "pattern": r"zotapay_(\d{4}-\d{2}-\d{2})(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%Y-%m-%d",
        "is_renamed": True,
        "processor": "zotapay",
        "type_group": None,
        "date_column": None,
        "header_row": None,
        "dest_dir": None
    },
    "barclays_renamed": {
        "pattern": r"barclays_(\d{4}-\d{2}-\d{2})(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%Y-%m-%d",
        "is_renamed": True,
        "processor": "barclays",
        "type_group": None,
        "date_column": None,
        "header_row": None,
        "dest_dir": None
    },
    "barclaycard_renamed": {
        "pattern": r"barclaycard_(\d{4}-\d{2}-\d{2})(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%Y-%m-%d",
        "is_renamed": True,
        "processor": "barclaycard",
        "type_group": None,
        "date_column": None,
        "header_row": None,
        "dest_dir": None
    },
    "payok_renamed": {
        "pattern": r"payok_(\d{4}-\d{2}-\d{2})(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%Y-%m-%d",
        "is_renamed": True,
        "processor": "payok",
        "type_group": None,
        "date_column": None,
        "header_row": None,
        "dest_dir": None
    },
    "sinterio_renamed": {
        "pattern": r"sinterio_(\d{4}-\d{2}-\d{2})(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%Y-%m-%d",
        "is_renamed": True,
        "processor": "sinterio",
        "type_group": None,
        "date_column": None,
        "header_row": None,
        "dest_dir": None
    },
    "xbo_renamed": {
        "pattern": r"xbo_(\d{4}-\d{2}-\d{2})(?i:\.csv|\.xlsx|\.xls)",
        "date_format": "%Y-%m-%d",
        "is_renamed": True,
        "processor": "xbo",
        "type_group": None,
        "date_column": None,
        "header_row": None,
        "dest_dir": None
    }
})

UK_ONLY_PROCESSORS = {"barclays", "barclaycard", "safechargeuk"}


def detect_processor_from_name(filename):
    """Detect processor name from filename based on keywords."""
    filename_lower = filename.lower()
    if filename_lower.startswith("crm_"):
        return "crm"
    if "processed-transactions-report" in filename_lower:  # NEW: catches the updated TrustPayments raw files
        return "trustpayments"
    if "transactionlog" in filename_lower:
        return "powercash"
    if "transactionreport" in filename_lower:
        return "barclays"
    if "transactions report" in filename_lower:
        return "xbo"
    if "transaction order" in filename_lower:
        return "payok"
    if re.match(r"transactions_\d{12}_\d{12}", filename_lower) or "s-interio" in filename_lower:
        return "sinterio"
    processors = [
        "safecharge", "safechargeuk", "bitpay", "ezeebill", "paypal", "zotapay", "paymentasia", "powercash",
        "trustpayments", "skrill", "neteller", "shift4", "barclays", "barclaycard", "xbo", "payok", "sinterio"
    ]
    for processor in processors:
        if processor in filename_lower:
            return processor
    return "unknown"


def read_file_headers(file_path: Path, header_row: int = 0):
    """Return the column names of a raw file (header row only), or None if it can't be read."""
    try:
        if file_path.suffix.lower() in ['.xls', '.xlsx']:
            df = pd.read_excel(file_path, header=header_row, nrows=0)
        else:
            df = pd.read_csv(file_path, header=header_row, nrows=0)
        return [str(c).strip() for c in df.columns]
    except Exception as e:
        logging.error(f"Could not read headers of {file_path}: {e}")
        return None


def file_has_required_columns(file_path: Path, config: dict) -> bool:
    """Confirm a file's content matches the processor by checking for its identifying columns."""
    required = config.get("required_columns")
    if not required:
        return True
    columns = read_file_headers(file_path, config.get("header_row") or 0)
    if columns is None:
        return False
    missing = [c for c in required if c not in columns]
    if missing:
        logging.warning(f"{file_path.name} is missing identifying columns {missing}")
        return False
    return True


def is_sinterio_file(file_path: Path) -> bool:
    """Identify an S-interio export by its columns, whatever the file is called."""
    if file_path.name.lower().startswith("crm"):
        return False
    config = PROCESSOR_PATTERNS["sinterio"]
    columns = read_file_headers(file_path, config["header_row"]) or []
    return all(c in columns for c in config["required_columns"])


def extract_date_from_file(file_path: Path, date_column: str = None, header_row: int = 0, processor=None, config=None):
    """
    Extract the most recent date from the file content if no date in filename.
    - Returns YYYY-MM-DD or custom format for powercash, or None if failed.
    - Logs available columns for debugging.
    - For skrill/neteller, checks both Time (CET) and Time (UTC).
    """
    if not date_column:
        return None
    try:
        if file_path.suffix.lower() in ['.xls', '.xlsx']:
            try:
                df = pd.read_excel(file_path, engine='openpyxl', header=header_row)
            except Exception as e:
                logging.error(f"Initial read failed for {file_path} with openpyxl: {e}")
                df = pd.read_excel(file_path, engine='xlrd', header=header_row)
        else:
            df = pd.read_csv(file_path, header=header_row)
        logging.info(f"Processing file: {file_path}")
        logging.info(f"Columns in {file_path}: {df.columns.tolist()}")
        if date_column in df.columns:
            # Prefer the in-file date format when it differs from the filename's date format
            date_format = (config.get("content_date_format") or config.get("date_format")) if config else None
            if date_format:
                dates = pd.to_datetime(df[date_column], format=date_format, errors='coerce')
            else:
                dates = pd.to_datetime(df[date_column], errors='coerce')
            max_date = dates.max()
            if pd.notna(max_date):
                if processor == "powercash":
                    return max_date.strftime('%Y-%m-%d')
                return max_date.strftime('%Y-%m-%d')
            logging.warning(f"No valid maximum date found in {date_column} for {file_path}")
        logging.warning(f"Column {date_column} not found or no valid dates in {file_path}")
        if date_column in ["Time (CET)", "Time (UTC)"]:
            columns = df.columns
            if "Time (UTC)" in columns and date_column == "Time (UTC)":
                dates = pd.to_datetime(df["Time (UTC)"], errors='coerce')
                max_date = dates.max()
                if pd.notna(max_date):
                    logging.info(f"Using max Time (UTC) for {file_path}")
                    return max_date.strftime('%Y-%m-%d')
            elif "Time (CET)" in columns and date_column == "Time (CET)":
                dates = pd.to_datetime(df["Time (CET)"], errors='coerce')
                max_date = dates.max()
                if pd.notna(max_date):
                    logging.info(f"Using max Time (CET) for {file_path}")
                    return max_date.strftime('%Y-%m-%d')
        if "zotapay" in file_path.name:
            for col in ["Created At", "Completed Time", "Date"]:
                if col in df.columns:
                    dates = pd.to_datetime(df[col], errors='coerce')
                    max_date = dates.max()
                    if pd.notna(max_date):
                        return max_date.strftime('%Y-%m-%d')
    except Exception as e:
        logging.error(f"Date extraction failed for {file_path}: {e}")
    return None


def get_regulation_from_processor(processor_name: str) -> str:
    """Determine regulation (UK or ROW) based on processor name."""
    processor_lower = processor_name.lower()
    if processor_lower in UK_ONLY_PROCESSORS:
        return "uk"
    return "row"


def plan_raw_file(file_path: Path, forced_date: str = None):
    """
    Work out where a raw file should go, without touching it.
    Returns (plans, reason): plans is a list of candidates in the order they should be tried,
    each {"processor", "new_name", "regulations", "is_crm"}; reason explains why there are none.
    Shared by the renamer and the pre-check at Start Processing so both always agree.
    """
    filename = file_path.name.lower()
    plans = []
    reasons = []
    for processor, config in PROCESSOR_PATTERNS.items():
        match = re.match(config["pattern"], filename)
        if not match:
            continue
        processor_original = config.get("processor", processor)
        try:
            if not config.get("is_renamed") and not file_has_required_columns(file_path, config):
                logging.warning(f"{filename} matched the {processor_original} filename pattern but its content "
                                f"does not look like a {processor_original} file, skipping")
                reasons.append(f"its name looks like a {processor_original} file, but its columns don't match "
                               f"a {processor_original} report (or it couldn't be opened)")
                continue
            date_str = None
            if config.get("is_renamed"):
                type_group = config.get("type_group")
                date_group = 1 if type_group is None else type_group + 1
                date_raw = match.group(date_group)
                date_str = datetime.strptime(date_raw, config["date_format"]).strftime('%Y-%m-%d')
            else:
                date_group = config.get("date_group")
                # The date group can be optional (e.g. PayPal "Download.CSV" vs "Download-2026-11-18T...csv"),
                # so only use it when it actually captured something; otherwise fall back to the file content.
                if date_group is not None and match and len(match.groups()) >= date_group and match.group(date_group):
                    date_raw = match.group(date_group)
                    if processor_original == "xbo" and date_raw:
                        date_raw = date_raw.replace(' ̸ ', '/').replace(' ‒ ', '-').strip()
                        date_obj = datetime.strptime(date_raw, '%m/%d/%Y')
                        date_str = date_obj.strftime('%Y-%m-%d')
                    elif config["date_format"]:
                        date_str = datetime.strptime(date_raw, config["date_format"]).strftime('%Y-%m-%d')
                    else:
                        date_str = date_raw
                elif config["date_column"] and config["header_row"] is not None:
                    date_str = extract_date_from_file(
                        file_path, config["date_column"], config["header_row"], processor_original, config
                    )
                    if not date_str:
                        logging.warning(f"No date found for {filename} with {processor_original}, skipping")
                        reasons.append(f"no date could be found in it as a {processor_original} file")
                        continue
            if forced_date:
                date_str = forced_date

            if not date_str and not config.get("is_renamed"):
                logging.warning(f"No date available for {filename} with {processor_original}, skipping")
                reasons.append(f"no date could be found for it as a {processor_original} file")
                continue

            if config.get("is_renamed"):
                new_name = file_path.name
            else:
                if processor_original == "paymentasia" and config["type_group"] and match.group(config['type_group']):
                    new_name = f"{processor_original}_{'deposits' if match.group(config['type_group']) == 'transactions' else 'withdrawals'}_{date_str}{file_path.suffix.lower()}" if date_str else file_path.name
                else:
                    new_name = f"{processor_original}_{date_str}{file_path.suffix.lower()}" if date_str else file_path.name

            is_crm = "crm" in processor
            if processor == "crm" or processor.endswith("_renamed") and "crm" in processor:
                regulations = ['row', 'uk']
            else:
                regulations = [get_regulation_from_processor(processor_original)]
            plans.append({"processor": processor_original, "new_name": new_name,
                          "regulations": regulations, "is_crm": is_crm})
        except (ValueError, IndexError) as e:
            logging.error(f"Processing failed for {filename} with {processor_original}: {e}")
            reasons.append(f"it couldn't be processed as a {processor_original} file ({e})")

    # S-interio is also identified by its columns, so an export with any other name still works.
    # It goes first: the content is stronger evidence than a name that happens to fit another processor.
    if not any(p["processor"] == "sinterio" for p in plans) and is_sinterio_file(file_path):
        config = PROCESSOR_PATTERNS["sinterio"]
        date_str = forced_date or extract_date_from_file(
            file_path, config["date_column"], config["header_row"], "sinterio",
            {"content_date_format": "%Y-%m-%d %H:%M:%S"}
        )
        if date_str:
            plans.insert(0, {"processor": "sinterio",
                             "new_name": f"sinterio_{date_str}{file_path.suffix.lower()}",
                             "regulations": [get_regulation_from_processor("sinterio")], "is_crm": False})
        else:
            reasons.append("no date could be found in it as a sinterio file")

    # Fallback when a date is given: rename by the name alone (e.g. "crm_..." or a known keyword)
    if forced_date:
        processor = detect_processor_from_name(filename)
        if processor == "crm":
            plans.append({"processor": "crm", "new_name": f"crm_{forced_date}{file_path.suffix.lower()}",
                          "regulations": ['row', 'uk'], "is_crm": True})
        elif processor != "unknown":
            type_suffix = ""
            if processor == "paymentasia":
                if "payout" in filename or "withdrawal" in filename or "withdraw" in filename:
                    type_suffix = "_withdrawals"
                else:
                    type_suffix = "_deposits"
            plans.append({"processor": processor, "new_name": f"{processor}{type_suffix}_{forced_date}{file_path.suffix.lower()}",
                          "regulations": [get_regulation_from_processor(processor)], "is_crm": False})

    if plans:
        return plans, None
    if not reasons:
        logging.warning(f"No pattern match for {filename}, leaving in {INCOMING_DIR}. Available patterns: {list(PROCESSOR_PATTERNS.keys())}")
        return [], "its name doesn't match any known processor or CRM file"
    return [], "; ".join(reasons)


def rename_raw_file(file_path: Path, forced_date: str = None):
    """
    Detect processor, extract date and type, rename, and move the file to regulation-specific dir.
    - For CRM, use copy to duplicate to both regulations, then remove original if successful.
    - Returns True if renamed or moved, False otherwise.
    """
    filename = file_path.name
    plans, _ = plan_raw_file(file_path, forced_date)
    for plan in plans:
        moved = False
        for reg in plan["regulations"]:
            dirs = setup_dirs_for_reg(reg, create=True)
            dest_dir = dirs['crm_dir'] if plan["is_crm"] else dirs['processor_dir']
            dest_path = dest_dir / plan["new_name"]
            if dest_path.exists():
                logging.warning(f"Destination {dest_path} exists, skipping {filename} for {reg}")
                continue
            if plan["is_crm"]:
                copyfile(str(file_path), str(dest_path))
                action = "Copied"
            else:
                move(str(file_path), str(dest_path))
                action = "Moved"
            logging.info(f"{action} {filename} to {dest_path} for {reg.upper()}")
            moved = True
        if moved and plan["is_crm"] and file_path.exists():
            file_path.unlink()
            logging.info(f"Removed original CRM file {filename} after copying to both regulations")
        if moved:
            return True
    return False


def run_renamer(incoming_dir: Path = INCOMING_DIR, forced_date: str = None):
    """
    Scan incoming_dir for raw files, rename where needed, and move to regulation-specific dirs.
    Returns the names of files that were left behind (not used).
    """
    renamed_count = 0
    left_behind = []
    incoming_dir.mkdir(parents=True, exist_ok=True)
    files_found = [str(f) for f in incoming_dir.glob("*.*")]
    logging.info(f"Files found in {incoming_dir}: {files_found}")
    if not files_found:
        logging.info("No files found in the directory to process.")
    for file in incoming_dir.glob("*.*"):
        if file.is_file() and file.suffix.lower() in ['.csv', '.xlsx', '.xls']:
            logging.info(f"Checking file: {file} (suffix: {file.suffix}, lower: {file.suffix.lower()})")
            try:
                if rename_raw_file(file, forced_date=forced_date):
                    renamed_count += 1
                    continue
            except Exception as e:
                logging.error(f"Unexpected error processing {file}: {e}")
            left_behind.append(file.name)
    logging.info(f"Processed {renamed_count} files. Unrecognized files remain in {incoming_dir}.")
    if left_behind:
        logging.warning(f"Files NOT used in this run: {left_behind}")
    return left_behind


if __name__ == "__main__":
    run_renamer()