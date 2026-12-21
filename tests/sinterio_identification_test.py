"""
Tests for identifying S-interio from the processor file and from the CRM file. All data here is made up.
Run from the project root: python -m unittest tests.sinterio_identification_test
"""
import tempfile
import unittest
from pathlib import Path

import pandas as pd

from src.files_renamer import is_sinterio_file, plan_raw_file
from src.preprocess import extract_crm_transaction_id
from src.reports_creator import normalize_psp_names

PAYMENT_ID = "11111111-2222-3333-4444-555555555555"
SINTERIO_ROW = {
    "Payment Public ID": PAYMENT_ID, "Merchant Order ID": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
    "MID": "Test-MID", "Transaction Date": "2026-12-03 10:00:00", "Type": "sale", "Status": "success",
    "Payer Return URL": "https://example.com/",
}


class ProcessorFileTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)

    def make(self, name, row):
        path = Path(self._tmp.name) / name
        df = pd.DataFrame([row])
        df.to_csv(path, index=False) if path.suffix == ".csv" else df.to_excel(path, index=False)
        return path

    def assert_row_sinterio(self, path, forced_date=None):
        plan = plan_raw_file(path, forced_date)[0][0]
        self.assertEqual((plan["processor"], plan["new_name"], plan["regulations"], plan["is_crm"]),
                         ("sinterio", f"sinterio_2026-12-03{path.suffix}", ["row"], False))

    def test_original_name(self):
        self.assert_row_sinterio(self.make("transactions_202612030000_202612032359.xlsx", SINTERIO_ROW))

    def test_any_other_name(self):
        for name in ("export.xlsx", "my file.csv"):
            with self.subTest(name):
                self.assert_row_sinterio(self.make(name, SINTERIO_ROW))
                self.assert_row_sinterio(self.make(name, SINTERIO_ROW), forced_date="2026-12-03")

    def test_content_wins_over_another_processors_name(self):
        self.assert_row_sinterio(self.make("skrill_2026-12-03.xlsx", SINTERIO_ROW))

    def test_other_files_are_not_sinterio(self):
        other = self.make("export.xlsx", {"Transaction ID": "1", "Date": "2026-12-03"})
        self.assertFalse(is_sinterio_file(other))
        self.assertEqual(plan_raw_file(other)[0], [])


class CrmRowsTest(unittest.TestCase):
    def label(self, psp, comment, name="Deposit"):
        df = pd.DataFrame([{"Name": name, "PSP name": psp, "Method of Payment": None, "Internal Comment": comment}])
        return normalize_psp_names(df, "row")["PSP name"].iloc[0]

    def test_identified_by_comment(self):
        for psp in ("SInterio", "BridgerPay", None):
            with self.subTest(psp=psp):
                self.assertEqual(self.label(psp, f"x ,More Comment:SInterio${PAYMENT_ID}"), "sinterio")

    def test_identified_by_psp_name(self):
        self.assertEqual(self.label("S-Interio", None), "sinterio")

    def test_others_unchanged(self):
        self.assertEqual(self.label("Safecharge", "x ,More Comment:SafeCharge$1120000008081400936"), "safecharge")
        self.assertEqual(self.label("BridgerPay", f"More Comment:SInterio${PAYMENT_ID}", "Withdrawal"), "bridgerpay")

    def test_payment_id_extracted(self):
        for tag in ("SInterio", "S-Interio", "sinterio"):
            with self.subTest(tag):
                self.assertEqual(extract_crm_transaction_id(f"x ,More Comment:{tag}${PAYMENT_ID}", "sinterio"), PAYMENT_ID)


if __name__ == "__main__":
    unittest.main()
