"""
Copyright 2026 Saar Yanin
Licensed under the Apache License 2.0 with Commons Clause
See LICENSE for details.

Script: shifts_handler.py
Description: This script processes unmatched shifted deposits that occur after a specified cutoff time for both ROW and UK regulations on a given date. It loads deposit matching files, filters for post-cutoff deposits, calculates the sum of matched amounts by currency using crm_amount, extracts and saves unmatched shifted rows in their raw CRM format by pulling from the original CRM files via transaction_ids, and updates the matching files by removing those shifted rows.

Key Features:
- Uses a user-selected cutoff time (21:00 or 22:00, default 22:00) chosen in the first window.
- Loads deposits_matching.xlsx for each regulation, converts crm_date to datetime for accurate filtering of post-cutoff unmatched deposits (match_status==0).
- Computes sums of crm_amount for matched shifted deposits (match_status==1) grouped by crm_currency, providing a dictionary of matched sums per regulation and currency.
- Extracts original unmatched shifted rows from the regulation's raw CRM file using transaction_ids, extracting each row's ID with its own processor's pattern; saves these rows in raw CRM format to unmatched_shifted_deposits.xlsx, which the next business day's run appends to its CRM data.
- Removes the shifted rows that were saved from the matching file; rows that can't be found in the raw CRM stay in the matching file with a warning.
- Handles logging for key actions, warnings for missing files or columns (e.g., crm_date, crm_amount), and errors during file operations.
- Edge cases: Skips processing if matching file is missing or empty; ensures date consistency by using the file's extracted date; supports both ROW and UK regulations independently.

Dependencies:
- logging (for detailed action and error logging)
- datetime and timedelta (for date and cutoff calculations)
- pandas (for DataFrame loading, filtering, grouping, and saving)
- relativedelta (from dateutil) (for potential date adjustments, though not directly used in core logic)
- src.config (for setup_dirs_for_reg)
- src.preprocess (for extract_crm_transaction_id function)
- src.utils (for categorize_regulation function)
"""
import logging
from datetime import datetime
import pandas as pd
from dateutil.relativedelta import relativedelta
from src.config import setup_dirs_for_reg
from src.preprocess import extract_crm_transaction_id  # Adjusted import based on your file name
from src.utils import categorize_regulation

# Configure logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")


# CRM shift cutoff hour. The CRM's shift timing isn't consistent (it doesn't reliably
# follow DST), so the user picks it in the first window. Defaults to 22:00.
DEFAULT_CUTOFF_HOUR = 22
_cutoff_hour = DEFAULT_CUTOFF_HOUR


def set_cutoff_hour(hour):
    """Set the CRM shift cutoff hour (21 or 22) chosen by the user."""
    global _cutoff_hour
    if hour not in (21, 22):
        raise ValueError(f"Cutoff hour must be 21 or 22, got {hour}")
    _cutoff_hour = hour
    logging.info(f"CRM shift cutoff set to {hour}:00")


def get_cutoff_hour():
    return _cutoff_hour


def get_cutoff_time(date_str):
    """Get the cutoff time for the given date, using the user-selected hour (21:00 or 22:00)."""
    date = datetime.strptime(date_str, "%Y-%m-%d")
    return date.replace(hour=_cutoff_hour, minute=0, second=0, microsecond=0)


def load_deposits_matching(date_str, regulation):
    """Load the deposits_matching.xlsx file for the given date and regulation."""
    dirs = setup_dirs_for_reg(regulation.lower())
    if regulation.lower() == "uk":
        matching_path = dirs["lists_dir"] / date_str / "uk_deposits_matching.xlsx"
    else:  # 'row'
        matching_path = dirs["lists_dir"] / date_str / "row_deposits_matching.xlsx"
    if not matching_path.exists():
        logging.error(
            f"Deposits matching file not found for {regulation} on {date_str}"
        )
        return pd.DataFrame()
    df = pd.read_excel(matching_path, dtype={"crm_transaction_id": str})
    if "crm_date" not in df.columns:
        logging.error(f"No 'crm_date' column in {regulation} deposits_matching file")
        return pd.DataFrame()
    df["crm_date"] = pd.to_datetime(df["crm_date"], errors="coerce")
    df = df.dropna(subset=["crm_date"])
    logging.info(f"Columns in {matching_path}: {df.columns.tolist()}")  # Add for debugging
    return df


def filter_shifted_deposits(df, cutoff):
    """Filter deposits after the cutoff time."""
    return df[df["crm_date"] > cutoff]


def calculate_matched_sum(shifted_df):
    """Calculate the sum of matched shifted deposits by crm_currency using crm_amount."""
    if (
        "crm_date" not in shifted_df.columns
        or "match_status" not in shifted_df.columns
        or "crm_currency" not in shifted_df.columns
        or "crm_amount" not in shifted_df.columns
    ):
        logging.warning(
            "Required columns (crm_date, match_status, crm_currency, crm_amount) not found"
        )
        return {}
    if shifted_df.empty:
        logging.info("Shifted DF is empty, returning empty dict")
        return {}
    min_date = shifted_df["crm_date"].min()
    if pd.isna(min_date):
        logging.warning("Min crm_date is NaT, skipping calculation")
        return {}
    min_date_str = min_date.strftime("%Y-%m-%d")
    cutoff = get_cutoff_time(min_date_str)
    matched_shifted = shifted_df[
        (shifted_df["match_status"] == 1) & (shifted_df["crm_date"] > cutoff)
    ]
    if matched_shifted.empty:
        logging.info("No matched shifted deposits found")
        return {}
    matched_sum = matched_shifted.groupby("crm_currency")["crm_amount"].sum().to_dict()
    return matched_sum  # Return only the currency sums dictionary


def update_matching_file(matching_path, shifted_unmatched_ids):
    """Update the matching file by removing rows with crm_transaction_id in shifted_unmatched_ids."""
    if not shifted_unmatched_ids:
        logging.info("No shifted unmatched IDs to remove from matching file")
        return
    df = pd.read_excel(matching_path, dtype={"crm_transaction_id": str})
    if "crm_transaction_id" not in df.columns:
        logging.warning(
            "'crm_transaction_id' column not found in matching file; skipping update"
        )
        return
    # Remove rows where crm_transaction_id is in shifted_unmatched_ids
    updated_df = df[~df["crm_transaction_id"].isin(shifted_unmatched_ids)]
    # Save back to the same path
    updated_df.to_excel(matching_path, index=False)
    logging.info(
        f"Updated matching file {matching_path} by removing {len(shifted_unmatched_ids)} shifted unmatched rows"
    )


def _crm_ids_for_processor(comments, processor):
    """Extract transaction IDs from CRM 'Internal Comment' values the same way preprocessing does."""
    if processor == "bridgerpay":
        return comments.astype(str).str.strip()
    return comments.apply(
        lambda c: extract_crm_transaction_id(c, processor) if pd.notna(c) else None
    )


def save_unmatched_shifted(shifted_df, date_str, regulation):
    """Save unmatched shifted deposits in the raw CRM file format and remove them from the matching file.

    The saved file is picked up by the next business day's run (reports_creator), which appends
    these raw CRM rows to that day's CRM data, so it must keep the raw CRM columns."""
    if shifted_df.empty:
        logging.info("No unmatched shifted deposits to save")
        return []
    unmatched_shifted = shifted_df[shifted_df["match_status"] == 0]
    if unmatched_shifted.empty:
        logging.info("No unmatched shifted deposits to save")
        return []
    unmatched_shifted = unmatched_shifted[unmatched_shifted["crm_transaction_id"].notna()]
    dirs = setup_dirs_for_reg(regulation.lower())
    unmatched_path = dirs["lists_dir"] / date_str / f"{regulation.lower()}_unmatched_shifted_deposits.xlsx"
    matching_path = dirs["lists_dir"] / date_str / f"{regulation.lower()}_deposits_matching.xlsx"

    # The renamer places the CRM file in the regulation's own crm_reports folder
    crm_file = dirs["crm_dir"] / f"crm_{date_str}.xlsx"
    if not crm_file.exists():
        logging.error(
            f"Raw CRM file not found at {crm_file}; shifted deposits for {regulation} "
            f"can't be saved for the next day and are left in the matching file"
        )
        return []
    crm_df = pd.read_excel(crm_file)
    crm_df.columns = crm_df.columns.str.strip()
    crm_df["regulation"] = crm_df["Site (Account) (Account)"].apply(categorize_regulation)
    # Filter raw CRM for Name == "Deposit" and specific regulation
    deposit_df = crm_df[crm_df["Name"] == "Deposit"]
    if regulation.lower() == "uk":
        deposit_df = deposit_df[deposit_df["regulation"] == "uk"]
    else:  # 'row'
        row_regs = ["mauritius", "cyprus", "australia"]
        deposit_df = deposit_df[deposit_df["regulation"].isin(row_regs)]

    # Match each shifted row back to the raw CRM using its own processor's ID pattern
    # (shifted rows can come from several processors).
    found_mask = pd.Series(False, index=deposit_df.index)
    found_ids = set()
    for processor, group in unmatched_shifted.groupby(
        unmatched_shifted["crm_processor_name"].astype(str).str.lower()
    ):
        wanted = set(group["crm_transaction_id"].astype(str))
        crm_ids = _crm_ids_for_processor(deposit_df["Internal Comment"], processor).astype(str)
        hits = crm_ids.isin(wanted)
        found_mask |= hits
        found_ids |= set(crm_ids[hits]) & wanted
    missing = set(unmatched_shifted["crm_transaction_id"].astype(str)) - found_ids
    if missing:
        logging.warning(
            f"{len(missing)} shifted {regulation} deposits not found in the raw CRM file; "
            f"left in the matching file: {sorted(missing)}"
        )
    if not found_ids:
        return []

    unmatched_crm_rows = deposit_df[found_mask]
    # Remove unwanted columns and computed ones, keep the raw CRM format
    columns_to_remove = [
        "(Do Not Modify) Monetary Transaction",
        "(Do Not Modify) Row Checksum",
        "(Do Not Modify) Modified On",
        "regulation",
    ]
    unmatched_crm_rows = unmatched_crm_rows.drop(
        columns=[col for col in columns_to_remove if col in unmatched_crm_rows.columns]
    )
    unmatched_crm_rows.to_excel(unmatched_path, index=False)
    logging.info(
        f"{len(unmatched_crm_rows)} unmatched shifted deposits saved to {unmatched_path} in raw CRM format"
    )
    # Only remove the rows that were actually saved for the next day
    update_matching_file(matching_path, found_ids)
    return sorted(found_ids)


def main(date_str):
    """Main function to process unmatched shifted deposits for a given date, for both ROW and UK."""
    cutoff = get_cutoff_time(date_str)
    # Process UK
    uk_deposits_df = load_deposits_matching(date_str, "uk")
    uk_shifted_deposits = (
        filter_shifted_deposits(uk_deposits_df, cutoff)
        if not uk_deposits_df.empty
        else pd.DataFrame()
    )
    uk_matched_sums = calculate_matched_sum(uk_shifted_deposits)
    save_unmatched_shifted(uk_shifted_deposits, date_str, "uk")
    # Process ROW
    row_deposits_df = load_deposits_matching(date_str, "row")
    row_shifted_deposits = (
        filter_shifted_deposits(row_deposits_df, cutoff)
        if not row_deposits_df.empty
        else pd.DataFrame()
    )
    row_matched_sums = calculate_matched_sum(row_shifted_deposits)
    save_unmatched_shifted(row_shifted_deposits, date_str, "row")
    # Combine matched sums or return separately
    matched_sums = {"uk": uk_matched_sums, "row": row_matched_sums}
    return matched_sums  # Return dict with regulation keys