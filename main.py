"""
Copyright 2026 Saar Yanin
Licensed under the Apache License 2.0 with Commons Clause
See LICENSE for details.

Script: main.py
Description: This script serves as the entry point for the CRM-Processor Reconciliation System application. It sets up the Python path to include the project root, src, and frontend directories for module imports (useful in script mode, ignored in executable), initializes the PyQt5 QApplication, creates and shows the initial ReconciliationWindow (first_window.py), and executes the application event loop.

Key Features:
- Path setup: Resolves the script's parent directory as root, inserts root, src, and frontend paths to sys.path for relative imports, ensuring compatibility when running as script or frozen executable.
- Application launch: Creates QApplication with sys.argv, instantiates ReconciliationWindow, shows it, and runs app.exec_() with sys.exit for proper termination.
- Edge cases: Handles frozen executable (via sys._MEIPASS potentially, but paths are relative); no additional logic beyond startup.

Dependencies:
- sys (for path manipulation and app exit)
- pathlib (for Path resolution)
- PyQt5 (QtWidgets for QApplication)
- frontend.first_window (for ReconciliationWindow class)
"""

import sys
from pathlib import Path

# Add project root and src to path for script running (ignored in EXE)
root_dir = Path(__file__).resolve().parent
sys.path.insert(0, str(root_dir))
sys.path.insert(0, str(root_dir / 'src'))
sys.path.insert(0, str(root_dir / 'frontend'))

from PyQt5.QtWidgets import QApplication
from frontend.first_window import ReconciliationWindow  # Adjusted import from frontend folder

def _show_unhandled_exception(exc_type, exc_value, exc_tb):
    """PyQt5 aborts the whole app (exit code 0xC0000409) on an unhandled exception in a button handler.
    Print the full traceback and show it in a message box instead, so the error is visible."""
    import traceback
    details = "".join(traceback.format_exception(exc_type, exc_value, exc_tb))
    print(details, file=sys.stderr)
    try:
        from PyQt5.QtWidgets import QMessageBox
        box = QMessageBox()
        box.setIcon(QMessageBox.Critical)
        box.setWindowTitle("Unexpected Error")
        box.setText(f"{exc_type.__name__}: {exc_value}")
        box.setDetailedText(details)
        box.exec_()
    except Exception:
        pass


if __name__ == '__main__':
    sys.excepthook = _show_unhandled_exception
    app = QApplication(sys.argv)
    window = ReconciliationWindow()
    window.show()
    sys.exit(app.exec_())