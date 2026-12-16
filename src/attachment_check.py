"""
Copyright 2026 Saar Yanin
Licensed under the Apache License 2.0 with Commons Clause
See LICENSE for details.

Script: attachment_check.py
Description: Checks the attached files when Start Processing is pressed, before anything is processed, so a file
that would otherwise be silently left out (unrecognized name or content, no date, a second file for the same
processor) or that can't be read is reported to the user with the reason.

Key Features:
- Uses files_renamer.plan_raw_file, the same decision logic the renamer uses, so the check and the real run agree.
- Flags two attached files that would end up as the same processor file for the date (only one would be used).
- Reads each file the way processing does (read_raw_processor_file + the deposit/withdrawal column standardizing)
  and reports any read error; for the CRM file it checks the columns processing relies on.

Dependencies:
- pandas, pathlib, logging
- src.files_renamer (plan_raw_file)
- src.preprocess (read_raw_processor_file, standardize_processor_columns_deposits/withdrawals)
"""
import logging
from pathlib import Path

import pandas as pd

from src.files_renamer import plan_raw_file
from src.preprocess import (
    read_raw_processor_file,
    standardize_processor_columns_deposits,
    standardize_processor_columns_withdrawals,
)

# Columns the CRM file must have for processing to work
CRM_REQUIRED_COLUMNS = [
    "Name", "PSP name", "Site (Account) (Account)", "Internal Comment", "Created On", "Amount", "Currency",
]


def _short_error(e: Exception) -> str:
    text = str(e).strip().splitlines()[0] if str(e).strip() else type(e).__name__
    if "not a zip file" in text.lower() or "unsupported format, or corrupt file" in text.lower():
        return "the file is damaged or isn't a real Excel file"
    return text if len(text) <= 200 else text[:200] + "..."


def _check_readable(path: Path, plan: dict):
    """Return None if the file can be read like processing will, else a reason."""
    processor = plan["processor"]
    try:
        if plan["is_crm"]:
            df = pd.read_excel(path, engine="openpyxl")
            df.columns = df.columns.astype(str).str.strip()
            missing = [c for c in CRM_REQUIRED_COLUMNS if c not in df.columns]
            if missing:
                return f"the CRM file is missing columns: {', '.join(missing)}"
            return None
        df = read_raw_processor_file(path, processor)
        standardize_processor_columns_deposits(df.copy(), processor)
        standardize_processor_columns_withdrawals(df.copy(), processor)
        return None
    except Exception as e:
        logging.exception(f"Attachment check: could not read {path.name} as {processor}")
        label = "CRM" if plan["is_crm"] else processor
        return f"it couldn't be read as a {label} file ({_short_error(e)})"


def check_attached_files(file_paths, date_str):
    """
    Check every attached file. Returns a list of (file name, reason, is_crm) for files that would not be used
    or would fail; an empty list means everything is fine.
    """
    problems = []
    taken = {}  # destination -> file name that claims it
    for file_path in file_paths:
        path = Path(file_path)
        is_crm_name = path.name.lower().startswith("crm")
        plans, reason = plan_raw_file(path, forced_date=date_str)
        if not plans:
            problems.append((path.name, reason, is_crm_name))
            continue
        plan = plans[0]
        destination = (plan["is_crm"], plan["new_name"].lower())
        if destination in taken:
            problems.append((
                path.name,
                f"it's a second {plan['processor']} file for this date (already have {taken[destination]}); "
                f"only one can be used",
                plan["is_crm"],
            ))
            continue
        read_problem = _check_readable(path, plan)
        if read_problem:
            problems.append((path.name, read_problem, plan["is_crm"]))
            continue
        # Only a readable file claims the slot, so a broken copy never blocks a good one
        taken[destination] = path.name
    return problems
