"""
Copyright 2026 Saar Yanin
Licensed under the Apache License 2.0 with Commons Clause
See LICENSE for details.

Script: first_window.py
Description: This script creates the initial GUI window for the CRM-Processor Reconciliation System using PyQt5. It allows users to input currency exchange rates, select a date (defaulting to the previous business day), attach CRM and processor files via drag-and-drop or file dialog, validates inputs, saves rates to CSV files for both ROW and UK regulations, clears previous processing directories for the selected date in both regulations, and transitions to the second window for further processing.

Key Features:
- GUI setup: Configures window with header, currency rate inputs with reciprocal calculations, date selector with calendar popup and validation (dd/MM/yyyy format), file attachment button supporting drag-and-drop and multi-file selection.
- File handling: Copies attached files to a shared raw directory (RAW_ATTACHED_FILES), detects processors using keyword matching and regex patterns from PROCESSOR_PATTERNS, prevents duplicates and multiple CRM files, checks for unrecognized files and prompts renaming.
- Date management: Defaults to previous business day (skipping weekends), uses QCalendarWidget for selection with layout adjustments for 6-row months, positions popup relative to screen boundaries.
- Rate inputs: Handles USD to EUR/GBP/MYR/CNY with placeholders, auto-updates reciprocal labels, calculates EUR/GBP from USD rates if available, includes reciprocals in saved data.
- Processing initiation: Validates attachments and rates, clears regulation-specific directories (output, lists, processed crm/processors) for ROW and UK using setup_dirs_for_reg, copies rates CSV to both regulations' rates_dir, opens SecondWindow with selected date.
- Startup cleanup: On every program launch, completely clears ALL files inside the four raw input folders (ROW/data/crm_reports, ROW/data/processor_reports, UK/data/crm_reports, UK/data/processor_reports) to prevent any data leaks from previous dates/runs.
- Full xbo support (ROW regulation): filename format xbo_YYYY-MM-DD. Added to detection logic and row_processors list so the program works whether you attach the xbo file or not (fixes "processor_names must match length of file_paths" error when switching between dates with different file sets).
- Reset functionality: Clears inputs, attachments, and raw directory files, resets UI.
- Edge cases: Handles invalid dates with warnings, unrecognized files by resetting attachments, duplicate drops/selections with messages, stylesheet for disabled buttons and focus effects, logging for debug.

Dependencies:
- os (for path operations)
- shutil (for file copying and directory removal)
- PyQt5 (QtWidgets, QtCore, QtGui for GUI components, layouts, validators, timers)
- pandas (for DataFrame creation and CSV saving of rates)
- re (for regex in processor detection)
- src.config (for RATES_DIR, RAW_ATTACHED_FILES, setup_dirs_for_reg)
- src.files_renamer (for PROCESSOR_PATTERNS)
- sys (for app execution)
- second_window (for SecondWindow class)
"""

import os
import shutil
from pathlib import Path
from PyQt5.QtWidgets import (
    QApplication, QWidget, QVBoxLayout, QHBoxLayout, QLabel, QLineEdit,
    QPushButton, QGridLayout, QFileDialog, QMessageBox, QCalendarWidget,
    QToolButton, QSizePolicy, QTableView, QRadioButton, QButtonGroup
)
from PyQt5.QtCore import Qt, QDate, QRegExp, QTimer
from PyQt5.QtGui import QRegExpValidator
from second_window import SecondWindow
import pandas as pd
import re
from src.config import RATES_DIR, RAW_ATTACHED_FILES, setup_dirs_for_reg
from src.files_renamer import PROCESSOR_PATTERNS, is_sinterio_file
from src.shifts_handler import set_cutoff_hour, DEFAULT_CUTOFF_HOUR
from src.attachment_check import check_attached_files
import sys


class DropButton(QPushButton):
    def __init__(self, text, window, parent=None):
        super().__init__(text, parent)
        self.window = window
        self.setAcceptDrops(True)
        self.setMinimumHeight(250)

    def dragEnterEvent(self, event):
        if event.mimeData().hasUrls():
            event.acceptProposedAction()
            if not self.window.crm_file and not self.window.processor_files:
                self.setStyleSheet("""
                    border: 4px dashed #4a90e2;
                    background: #e6f0fa;
                    min-height: 250px;
                    border-radius: 8px;
                """)
            print("Drag enter accepted")

    def dropEvent(self, event):
        mime_data = event.mimeData()
        if mime_data.hasUrls():
            file_paths = [u.toLocalFile() for u in mime_data.urls()]
            try:
                for source_path in file_paths:
                    file_name = os.path.basename(source_path)
                    if file_name in self.window.moved_files:
                        self.window.show_warning("Duplicate Drop", f"{file_name} already moved.")
                        continue
                    if file_name.startswith("crm_"):
                        if self.window.crm_file:
                            self.window.show_warning("Duplicate CRM", "CRM file already set. Only one allowed.")
                            continue
                        dest_path = RAW_ATTACHED_FILES / file_name
                        shutil.copy(str(source_path), str(dest_path))
                        self.window.crm_file = str(dest_path)
                        self.window.moved_files.add(file_name)
                    else:
                        dest_path = RAW_ATTACHED_FILES / file_name
                        shutil.copy(str(source_path), str(dest_path))
                        self.window.processor_files.append(str(dest_path))
                        self.window.moved_files.add(file_name)
                self.window.update_upload_button()
            except Exception as e:
                print(f"Drop error: {e}")
                self.window.show_error("Error", f"Failed to process drop: {e}")
                self.setStyleSheet("")
        event.accept()

    def dragMoveEvent(self, event):
        if event.mimeData().hasUrls():
            event.acceptProposedAction()

    def dragLeaveEvent(self, event):
        self.window.update_upload_button()
        if event is not None:
            event.accept()


class ReconciliationWindow(QWidget):
    def __init__(self):
        super().__init__()
        self.crm_file = None
        self.processor_files = []
        self.date_button = None  # Add this for the custom calendar button
        self.valid_date_str = None  # Track valid date string
        self.moved_files = set()  # Track moved file names to avoid duplicates
        self.initUI()

        # NEW: Clear ALL files in the four raw input folders on every program launch
        # (prevents data leaks from previous dates and guarantees clean ROW/UK separation under temp/)
        self._clear_raw_input_folders()
        self._attach_files_from_raw_folder()

    def _attach_files_from_raw_folder(self):
        """Attach the files already in raw_attached_files, so they are used without selecting them again."""
        for file in sorted(RAW_ATTACHED_FILES.glob("*.*")):
            if (not file.is_file() or file.name.startswith("~$")
                    or file.suffix.lower() not in (".csv", ".xlsx", ".xls")):
                continue
            if file.name.startswith("crm_"):
                if self.crm_file:
                    print(f"More than one CRM file in {RAW_ATTACHED_FILES}, not attaching {file.name}")
                    continue
                self.crm_file = str(file)
            else:
                self.processor_files.append(str(file))
            self.moved_files.add(file.name)
            print(f"Attached from raw folder: {file.name}")
        self.update_upload_button()

    def _clear_raw_input_folders(self):
        """Clear ALL files in the raw input folders (crm_reports + processor_reports)
        for BOTH ROW and UK on every startup. This runs before any GUI interaction
        or file attachment to ensure zero data leaks from previous runs/dates."""
        print("=== STARTUP CLEANUP: Clearing raw input folders for ROW + UK ===")
        for reg in ['row', 'uk']:
            try:
                dirs = setup_dirs_for_reg(reg, create=True)
                for key in ['crm_dir', 'processor_dir']:
                    folder = dirs.get(key)
                    if folder and folder.exists():
                        removed = 0
                        for file in folder.glob("*"):
                            if file.is_file() and file.name != ".gitkeep":
                                try:
                                    file.unlink()
                                    removed += 1
                                except Exception as e:
                                    print(f"  Warning: Could not delete {file.name} in {reg.upper()}/{folder.name}: {e}")
                        print(f"  ✓ Cleared {removed} files from {reg.upper()}/{folder.name}")
                    else:
                        print(f"  {reg.upper()}/{key} not found (will be created later)")
            except Exception as e:
                print(f"  Error during {reg.upper()} cleanup: {e}")
        print("=== RAW INPUT FOLDERS FULLY CLEARED - READY FOR NEW RUN ===\n")

    def _detect_processor(self, filename):
        """Detect processor name from filename based on keywords."""
        filename_lower = filename.lower()
        if filename_lower.startswith("crm_"):
            return "crm"
        if "transactionlog" in filename_lower:
            return "powercash"
        if "transaction order" in filename_lower:
            return "payok"
        processors = [
            "safecharge", "safechargeuk", "bitpay", "ezeebill", "paypal", "zotapay", "paymentasia", "powercash",
            "trustpayments", "paysafe", "skrill", "neteller", "shift4", "barclays", "barclaycard",
            "xbo",   # ← NEW: full xbo support (ROW)
            "payok",
            "sinterio"
        ]
        for processor in processors:
            if processor in filename_lower:
                return processor
        return "unknown"

    def initUI(self):
        self.setWindowTitle('CRM-Processor Reconciliation System')
        self._setup_stylesheet()
        self._setup_geometry()

        main_layout = QVBoxLayout()
        main_layout.setSpacing(20)
        main_layout.setContentsMargins(20, 20, 20, 20)
        self.setLayout(main_layout)

        self._setup_header(main_layout)
        self._setup_currency_section(main_layout)
        self._setup_file_section(main_layout)
        self._setup_button_layout(main_layout)

    def _setup_stylesheet(self):
        app = QApplication.instance()
        app.setStyleSheet("""
            QWidget {
                font-family: 'Segoe UI', Arial, sans-serif;
                background: qlineargradient(x1:0, y1:0, x2:0, y2:1, stop:0 #4a90e2, stop:1 #d3d8e8);
                border-radius: 10px;
                padding: 10px;
            }
            QLabel {
                color: #1a252f;
                font-weight: 500;
            }
            QLineEdit {
                padding: 8px;
                border: 2px solid #dfe6e9;
                border-radius: 4px;
                font-size: 14px;
                max-width: 100px;
            }
            QLineEdit:focus {
                border-color: #4a90e2;
                box-shadow: 0 0 5px rgba(74, 144, 226, 0.3);
            }
            QPushButton {
                background: qlineargradient(x1:0, y1:0, x2:1, y2:1, stop:0 #4a90e2, stop:1 #357abd);
                color: #ffffff;
                border: none;
                padding: 12px 25px;
                border-radius: 6px;
                font-size: 16px;
                font-weight: 600;
            }
            QPushButton:hover {
                background: qlineargradient(x1:0, y1:0, x2:1, y2:1, stop:0 #357abd, stop:1 #2a609d);
                box-shadow: 0 4px 10px rgba(74, 144, 226, 0.4);
            }
            QPushButton:disabled {
                background: #b0b7c3;
                color: #ffffff;
                cursor: not-allowed;
                box-shadow: none;
            }
            .section {
                background: #ffffff;
                border-radius: 8px;
                padding: 15px;
                margin-bottom: 15px;
                box-shadow: 0 2px 5px rgba(0, 0, 0, 0.1);
            }
            #upload-button {
                min-height: 200px;
                font-size: 24px;
                font-weight: bold;
            }
            #date-lineedit {
                padding: 8px;
                border: 2px solid #dfe6e9;
                border-radius: 4px 0 0 4px;
                font-size: 14px;
                background: #ffffff;
                color: #2c3e50;
                min-width: 80px;
            }
            #date-lineedit:focus {
                border-color: #4a90e2;
                box-shadow: 0 0 5px rgba(74, 144, 226, 0.3);
            }
            #date-button {
                padding: 8px 6px;
                border: 2px solid #dfe6e9;
                border-left: none;
                border-radius: 0 4px 4px 0;
                background: #ffffff;
                font-size: 14px;
                min-width: 14px;
                color: #1e90ff;
                font-weight: bold;
            }
            #plain-row {
                background: transparent;
                padding: 0;
            }
            #shift-pill {
                padding: 10px 14px;
            }
            #shift-radio {
                background: transparent;
                padding: 0;
                font-size: 13px;
                font-weight: 600;
                color: #2c3e50;
                spacing: 6px;
            }
            #shift-radio::indicator {
                width: 14px;
                height: 14px;
                border-radius: 9px;
                border: 2px solid #b2bec3;
                background: #ffffff;
            }
            #shift-radio::indicator:hover {
                border-color: #4a90e2;
            }
            #shift-radio::indicator:checked {
                border: 2px solid #4a90e2;
                background: qradialgradient(cx:0.5, cy:0.5, radius:0.5, fx:0.5, fy:0.5,
                    stop:0 #4a90e2, stop:0.45 #4a90e2, stop:0.55 #ffffff, stop:1 #ffffff);
            }
            #date-button:hover {
                background: #e1f5fe;
            }
            QCalendarWidget {
                background: #4a90e2;
                border: 1px solid #e9ecef;
                border-radius: 4px;
                min-width: 280px;
            }
            QCalendarWidget QAbstractItemView {
                background: #ffffff;
                color: #1e90ff;
            }
            QCalendarWidget QToolButton {
                background: #f0f0f0;
                color: #1e90ff;
                font-size: 12px;
                padding: 4px;
                border: none;
            }
            QCalendarWidget QToolButton:hover {
                background: #d1d7e0;
                color: #1a252f;
            }
            QCalendarWidget QMenu {
                background: #ffffff;
                color: #1e90ff;
            }
            QCalendarWidget QMenu::item:selected {
                background: #4a90e2;
                color: #ffffff;
            }
            QMessageBox {
                background-color: #ffffff;
                border: 2px solid #4a90e2;
                border-radius: 8px;
                padding: 10px;
            }
            QMessageBox QLabel {
                color: #1a252f;
            }
            QMessageBox QPushButton {
                background: #4a90e2;
                color: #ffffff;
                border: none;
                padding: 8px 16px;
                border-radius: 4px;
            }
            QMessageBox QPushButton:hover {
                background: #357abd;
            }
        """)

    def _setup_geometry(self):
        screen = QApplication.desktop().screenGeometry()
        self.setGeometry((screen.width() - 500) // 2, 50, 500, 600)

    def _setup_header(self, main_layout):
        header = QLabel('CRM-Processor Reconciliation System')
        header.setAlignment(Qt.AlignCenter)
        header.setStyleSheet("""
            background: qlineargradient(x1:0, y1:0, x2:1, y2:1, stop:0 #2c3e50, stop:1 #34495e);
            color: #ffffff;
            padding: 10px;
            border-radius: 6px;
            font-size: 24px;
            font-weight: 700;
        """)
        main_layout.addWidget(header)

    def _setup_currency_section(self, main_layout):
        currency_section = QWidget()
        currency_section.setObjectName("section")
        currency_layout = QVBoxLayout()
        currency_section.setLayout(currency_layout)

        currency_label = QLabel('💱 Currency Exchange Rates')
        currency_label.setStyleSheet("font-size: 18px; margin-bottom: 10px;")
        currency_layout.addWidget(currency_label)

        currency_grid = QGridLayout()
        currency_grid.setHorizontalSpacing(10)
        currency_grid.setVerticalSpacing(5)
        self.rate_inputs = {}
        rates = [('USD', 'EUR'), ('USD', 'GBP'), ('USD', 'MYR'), ('USD', 'CNY')]
        for i, (from_curr, to_curr) in enumerate(rates):
            label = QLabel(f"{from_curr}/{to_curr}")
            label.setStyleSheet("font-size: 12px;")
            input_field = QLineEdit()
            input_field.setPlaceholderText(
                f"{0.8706 if from_curr == 'USD' and to_curr == 'EUR' else 0.7561 if from_curr == 'USD' and to_curr == 'GBP' else 4.6800 if from_curr == 'USD' and to_curr == 'MYR' else 7.2450 if from_curr == 'USD' and to_curr == 'CNY' else ''}"
            )
            input_field.textChanged.connect(self.update_reciprocal_rates)
            calc_label = QLabel(f"{to_curr}/{from_curr}: 0.0000")
            calc_label.setStyleSheet("font-size: 10px; color: #6c757d; font-style: italic;")
            self.rate_inputs[f"{from_curr}_{to_curr}"] = (input_field, calc_label)
            currency_grid.addWidget(label, i, 0)
            currency_grid.addWidget(input_field, i, 1)
            currency_grid.addWidget(calc_label, i, 2)
        # Date and CRM shift time sit in the same grid as the rates so they line up
        # and share the same pill styling (small gap row before them).
        currency_grid.setRowMinimumHeight(len(rates), 6)
        self._setup_date_container(currency_grid, len(rates) + 1)
        currency_layout.addLayout(currency_grid)
        main_layout.addWidget(currency_section)

    def _setup_date_container(self, grid, row):
        date_layout = QHBoxLayout()
        date_label = QLabel("Date")
        date_label.setStyleSheet("font-size: 12px;")
        self.date_lineedit = QLineEdit()
        self.date_lineedit.setObjectName("date-lineedit")
        today = QDate.currentDate()
        yesterday = today.addDays(-1)
        if today.dayOfWeek() == 1:  # Monday (Qt: 1=Mon)
            yesterday = today.addDays(-3)  # Last Friday
        selected_date = yesterday.toString("dd/MM/yyyy")
        self.date_lineedit.setText(selected_date)
        self.date_lineedit.setMaximumWidth(90)
        self.valid_date_str = selected_date

        self.date_lineedit.setReadOnly(False)
        date_regex = QRegExp(r'^\d{1,2}/\d{1,2}/\d{4}$')
        validator = QRegExpValidator(date_regex)
        self.date_lineedit.setValidator(validator)
        self.date_lineedit.editingFinished.connect(self.on_date_edited)

        self.calendar = QCalendarWidget()
        self.calendar.setGridVisible(True)
        self.calendar.setVerticalHeaderFormat(QCalendarWidget.NoVerticalHeader)
        self.calendar.setWindowFlags(Qt.Popup)  # Removed FramelessWindowHint
        self.calendar.clicked.connect(self.calendar_date_selected)
        self.calendar.currentPageChanged.connect(self.update_calendar_layout)  # New: Handle page changes
        # Temporarily switch to a known 6-row month to compute max height
        orig_date = self.calendar.selectedDate()
        self.calendar.setSelectedDate(QDate(2025, 11, 1))  # November 2025 has 6 rows
        self.calendar.updateGeometry()
        self.calendar.adjustSize()
        max_height = self.calendar.sizeHint().height()
        self.calendar.setFixedHeight(max_height + 30)
        # Restore original date
        self.calendar.setSelectedDate(orig_date)

        self.date_button = QToolButton()
        self.date_button.setAutoFillBackground(True)
        self.date_button.setObjectName("date-button")
        self.date_button.setText("📅")
        self.date_button.clicked.connect(self.show_calendar_popup)

        date_layout.addWidget(self.date_lineedit)
        date_layout.addWidget(self.date_button)
        date_layout.addStretch(1)
        date_layout.setSpacing(0)
        date_layout.setContentsMargins(0, 0, 0, 0)

        date_widget = QWidget()
        date_widget.setObjectName("plain-row")
        date_widget.setLayout(date_layout)
        grid.addWidget(date_label, row, 0)
        grid.addWidget(date_widget, row, 1, 1, 2)

        # CRM shift time selector (below the date). The CRM shift timing isn't consistent,
        # so the user chooses it. Default is 22:00.
        shift_label = QLabel("CRM Shift Timing")
        shift_label.setStyleSheet("font-size: 12px;")
        shift_layout = QHBoxLayout()
        # Exclusive group: checking one radio unchecks the other
        self.shift_group = QButtonGroup(self)
        self.shift_group.setExclusive(True)
        for hour in (21, 22):
            radio = QRadioButton(f"{hour}:00")
            radio.setObjectName("shift-radio")
            radio.setCursor(Qt.PointingHandCursor)
            self.shift_group.addButton(radio, hour)
            shift_layout.addWidget(radio)
        self._reset_shift_time()
        shift_layout.addStretch(1)
        shift_layout.setSpacing(24)
        shift_layout.setContentsMargins(8, 0, 0, 0)
        # The holder keeps the app's gradient pill look, like the labels beside it
        shift_widget = QWidget()
        shift_widget.setObjectName("shift-pill")
        shift_widget.setLayout(shift_layout)
        grid.addWidget(shift_label, row + 1, 0)
        grid.addWidget(shift_widget, row + 1, 1, 1, 2)

    def _reset_shift_time(self):
        self.shift_group.button(DEFAULT_CUTOFF_HOUR).setChecked(True)

    def _setup_file_section(self, main_layout):
        file_section = QWidget()
        file_section.setObjectName("section")
        file_layout = QVBoxLayout()
        file_section.setLayout(file_layout)

        self.upload_btn = DropButton('📁 Attach Files Here', self)
        self.upload_btn.setObjectName("upload-button")
        self.upload_btn.clicked.connect(lambda: self.select_file('all'))
        self.upload_btn.setSizePolicy(QSizePolicy.Expanding, QSizePolicy.Minimum)
        file_layout.addWidget(self.upload_btn)

        main_layout.addWidget(file_section)

    def _setup_button_layout(self, main_layout):
        button_layout = QHBoxLayout()
        button_layout.addStretch(1)
        self.process_btn = QPushButton('Start Processing')
        self.process_btn.setEnabled(False)
        self.process_btn.clicked.connect(self.save_rates_and_process)
        button_layout.addWidget(self.process_btn)

        self.reset_btn = QPushButton('Reset')
        self.reset_btn.clicked.connect(self.reset_fields)
        button_layout.addWidget(self.reset_btn)
        button_layout.addStretch(1)
        main_layout.addLayout(button_layout)

    def update_upload_button(self):
        if self.crm_file or self.processor_files:
            num_files = len(self.processor_files) + (1 if self.crm_file else 0)
            self.upload_btn.setText(f"{num_files} Files Were Attached")
            self.upload_btn.setStyleSheet("""
                border: none;
                background: #2c3e50;
                color: #ffffff;
                font-size: 24px;
                font-weight: bold;
                min-height: 250px;
                border-radius: 8px;
            """)
        else:
            self.upload_btn.setText("📁 Attach Files Here")
            self.upload_btn.setStyleSheet("")
        self.check_files_ready()

    def update_calendar_layout(self, year, month):
        """Force layout update when the calendar page changes."""
        view = self.calendar.findChild(QTableView, "qt_calendar_calendarview")
        if view:
            QTimer.singleShot(0, lambda: view.verticalScrollBar().setValue(0))
        self.calendar.updateGeometry()
        self.calendar.repaint()

    def on_date_edited(self):
        """Validate and update date on editing finished."""
        text = self.date_lineedit.text()
        date = QDate.fromString(text, "dd/MM/yyyy")
        if date.isValid():
            self.valid_date_str = text
            self.calendar.setSelectedDate(date)
        else:
            self.date_lineedit.setText(self.valid_date_str)
            self.show_warning("Invalid Date", "Invalid date entered. Please use dd/MM/yyyy format and a valid date.")

    def calendar_date_selected(self, date):
        """Handle date selection from calendar popup."""
        self.date_lineedit.setText(date.toString("dd/MM/yyyy"))
        self.valid_date_str = date.toString("dd/MM/yyyy")
        self.calendar.hide()

    def show_calendar_popup(self):
        """Show the calendar popup at the button position."""
        if self.calendar.isVisible():
            self.calendar.hide()
        else:
            button_pos = self.date_button.mapToGlobal(self.date_button.rect().bottomLeft())
            desktop = QApplication.desktop()
            screen_index = desktop.screenNumber(button_pos)
            screen_geom = desktop.screenGeometry(screen_index)

            calendar_width = self.calendar.width()
            calendar_height = self.calendar.height()

            # Position below the button by default
            x_pos = button_pos.x() + 5
            y_pos = button_pos.y()

            # Clamp X to screen boundaries
            if x_pos + calendar_width > screen_geom.right():
                x_pos = screen_geom.right() - calendar_width
            if x_pos < screen_geom.left():
                x_pos = screen_geom.left()

            # Clamp Y to screen boundaries, flipping above button if no space below
            if y_pos + calendar_height > screen_geom.bottom():
                y_pos = button_pos.y() - calendar_height - self.date_button.height() - 5  # Flip above
            if y_pos < screen_geom.top():
                y_pos = screen_geom.top()

            self.calendar.move(x_pos, y_pos)
            self.calendar.show()

            # Existing scroll reset (keep this)
            view = self.calendar.findChild(QTableView, "qt_calendar_calendarview")
            if view:
                QTimer.singleShot(0, lambda: view.verticalScrollBar().setValue(0))

    def _confirm_attached_files(self, attached_files, selected_date):
        """Run the attachment check. Returns True to go on with processing, False to stop."""
        QApplication.setOverrideCursor(Qt.WaitCursor)
        try:
            problems = check_attached_files(attached_files, selected_date)
        finally:
            QApplication.restoreOverrideCursor()
        if not problems:
            return True

        lines = "\n".join(f"• {name}\n    {reason[:1].upper() + reason[1:]}" for name, reason, _ in problems)
        problem_names = {name for name, _, _ in problems}
        crm_problem = any(is_crm for _, _, is_crm in problems)
        usable_processors = [f for f in self.processor_files if os.path.basename(f) not in problem_names]

        msg = QMessageBox(self)
        msg.setIcon(QMessageBox.Warning)
        msg.setWindowTitle("Some files can't be used")
        if crm_problem or not usable_processors:
            reason = "the CRM file" if crm_problem else "at least one processor file"
            msg.setText(
                f"These files can't be used:\n\n{lines}\n\n"
                f"Processing needs {reason}, so it can't start. "
                f"Click Reset and attach the corrected files."
            )
            msg.setStandardButtons(QMessageBox.Ok)
            msg.exec_()
            return False

        msg.setText(
            f"These files would be left out of processing:\n\n{lines}\n\n"
            f"Continue without them? Or click Cancel, then Reset, and attach the corrected files."
        )
        continue_btn = msg.addButton("Continue Without Them", QMessageBox.AcceptRole)
        cancel_btn = msg.addButton("Cancel", QMessageBox.RejectRole)
        msg.setDefaultButton(cancel_btn)
        msg.exec_()
        if msg.clickedButton() is not continue_btn:
            return False

        # Drop the problem files so the renamer and processing don't pick them up
        for file_path in list(self.processor_files):
            if os.path.basename(file_path) in problem_names:
                if os.path.exists(file_path):
                    os.remove(file_path)
                self.processor_files.remove(file_path)
                self.moved_files.discard(os.path.basename(file_path))
        print(f"Continuing without: {sorted(problem_names)}")
        return True

    def show_warning(self, title, text):
        msg = QMessageBox(self)
        msg.setIcon(QMessageBox.NoIcon)
        msg.setWindowTitle(title)
        msg.setText(text)
        msg.exec_()

    def show_error(self, title, text):
        msg = QMessageBox(self)
        msg.setIcon(QMessageBox.NoIcon)
        msg.setWindowTitle(title)
        msg.setText(text)
        msg.exec_()

    def show_info(self, title, text):
        msg = QMessageBox(self)
        msg.setIcon(QMessageBox.NoIcon)
        msg.setWindowTitle(title)
        msg.setText(text)
        msg.exec_()

    def update_reciprocal_rates(self):
        for key, (input_field, calc_label) in self.rate_inputs.items():
            from_curr, to_curr = key.split('_')
            rate = float(input_field.text()) if input_field.text() else 0
            if rate > 0:
                calc_label.setText(f"{to_curr}/{from_curr}: {(1 / rate):.4f}")
            else:
                calc_label.setText(f"{to_curr}/{from_curr}: 0.0000")
        self.check_files_ready()

    def select_file(self, file_type):
        file_dialog = QFileDialog()
        if file_type == 'all':
            file_paths, _ = file_dialog.getOpenFileNames(self, "Select Files", "", "CSV Files (*.csv *.xlsx *.xls)")
            if file_paths:
                for source_path in file_paths:
                    file_name = os.path.basename(source_path)
                    if file_name in self.moved_files:
                        self.show_warning("Duplicate", f"{file_name} already selected.")
                        continue
                    if file_name.startswith("crm_"):
                        if self.crm_file:
                            self.show_warning("Duplicate CRM", "CRM file already set. Only one allowed.")
                            continue
                        dest_path = RAW_ATTACHED_FILES / file_name
                        shutil.copy(source_path, str(dest_path))
                        self.crm_file = str(dest_path)
                        self.moved_files.add(file_name)
                    else:
                        dest_path = RAW_ATTACHED_FILES / file_name
                        shutil.copy(source_path, str(dest_path))
                        self.processor_files.append(str(dest_path))
                        self.moved_files.add(file_name)
                self.update_upload_button()

    def check_files_ready(self):
        files_ready = bool(self.crm_file and self.processor_files)
        rates_entered = any(
            float(input_field.text()) if input_field.text() else 0 > 0
            for input_field, _ in self.rate_inputs.values()
        )
        self.process_btn.setEnabled(files_ready and rates_entered)

    def is_recognized(self, filename):
        filename_lower = filename.lower()
        if self._detect_processor(filename) != "unknown":
            return True
        for config in PROCESSOR_PATTERNS.values():
            if re.match(config["pattern"], filename_lower):
                return True
        return False

    def save_rates_and_process(self):
        unrecognized = []
        attached_files = []
        if self.crm_file:
            attached_files.append(self.crm_file)
        attached_files.extend(self.processor_files)
        for file_path in attached_files:
            file_name = os.path.basename(file_path)
            if not self.is_recognized(file_name) and not is_sinterio_file(Path(file_path)):
                unrecognized.append(file_name)
        if unrecognized:
            if len(unrecognized) == 1:
                msg = f"The file {unrecognized[0]} has not been recognized by the system. Please change its name according to the following format: processor name_YYYY-MM-DD for example: safecharge_2025-10-17."
            else:
                files_list = ", ".join(unrecognized)
                msg = f"The files {files_list} have not been recognized by the system. Please change their names according to the following format: processor name_YYYY-MM-DD for example: safecharge_2025-10-17."
            self.show_warning("Unrecognized Files", msg + "\nResetting the attached window. Please attach again after renaming.")
            self.reset_attachments()
            return

        selected_date = QDate.fromString(self.date_lineedit.text(), "dd/MM/yyyy").toString("yyyy-MM-dd")
        # Check every attached file up front, so a file that would be left out or can't be read
        # is reported now instead of being silently skipped during processing.
        if not self._confirm_attached_files(attached_files, selected_date):
            return
        set_cutoff_hour(self.shift_group.checkedId())
        row_processors = [
            'paypal', 'safecharge', 'powercash', 'shift4', 'skrill', 'neteller',
            'trustpayments', 'zotapay', 'bitpay', 'ezeebill', 'paymentasia', 'bridgerpay',
            'xbo',   # ← NEW: xbo is now fully supported
            'payok',
            'sinterio'
        ]
        uk_processors = [
            'safechargeuk', 'barclays', 'barclaycard'
        ]
        try:
            for reg in ['row', 'uk']:
                self._clear_directories_for_reg(reg, selected_date, row_processors if reg == 'row' else uk_processors)
        except PermissionError as e:
            # Usually an output/combined Excel file from a previous run is still open in Excel,
            # which locks it so it can't be deleted. Tell the user instead of crashing.
            locked = getattr(e, "filename", None) or str(e)
            print(f"Could not clear previous results, file is locked: {locked}")
            self.show_warning(
                "File In Use",
                f"This file is open in another program (probably Excel) and can't be replaced:\n\n{locked}\n\n"
                "Close it and click Start Processing again."
            )
            return

        rates_data = []
        for key, (input_field, _) in self.rate_inputs.items():
            from_curr, to_curr = key.split('_')
            rate = float(input_field.text()) if input_field.text() else 0
            if rate > 0:
                rates_data.append([from_curr, to_curr, rate])
                reciprocal_rate = 1 / rate
                if (to_curr, from_curr) not in [k.split('_') for k in self.rate_inputs.keys()]:
                    rates_data.append([to_curr, from_curr, reciprocal_rate])

        # Calculate EUR/GBP from USD/EUR and USD/GBP
        usd_eur_text = self.rate_inputs.get('USD_EUR', (QLineEdit(), None))[0].text()
        usd_gbp_text = self.rate_inputs.get('USD_GBP', (QLineEdit(), None))[0].text()
        usd_eur = float(usd_eur_text) if usd_eur_text else 0
        usd_gbp = float(usd_gbp_text) if usd_gbp_text else 0
        if usd_eur > 0 and usd_gbp > 0:
            eur_gbp = usd_gbp / usd_eur
            rates_data.append(['EUR', 'GBP', eur_gbp])

        if rates_data:
            df = pd.DataFrame(rates_data, columns=['from_currency', 'to_currency', 'rate'])
            file_path = RATES_DIR / f"rates_{selected_date}.csv"
            df.to_csv(file_path, index=False)
            for reg in ['row', 'uk']:
                dirs = setup_dirs_for_reg(reg, create=True)
                reg_rates_path = dirs['rates_dir'] / f"rates_{selected_date}.csv"
                shutil.copy(file_path, reg_rates_path)
            self.hide()
            self.open_second_window()
        else:
            self.show_warning("Error", "No valid rates entered.")

    def _clear_directories_for_reg(self, reg, selected_date, proc_list):
        dirs = setup_dirs_for_reg(reg, create=True)
        # Clear output dir for selected date
        output_date_dir = dirs['output_dir'] / selected_date
        if output_date_dir.exists():
            shutil.rmtree(output_date_dir)
            print(f"Cleared output dir for {selected_date} in {reg.upper()}")

        # Clear lists date folder
        lists_date = dirs['lists_dir'] / selected_date
        if lists_date.exists():
            shutil.rmtree(lists_date)
            print(f"Cleared lists/{selected_date} for {reg.upper()}")

        # Clear processed crm processor date folders
        for proc in proc_list:
            proc_date = dirs['processed_crm_dir'] / proc / selected_date
            if proc_date.exists():
                shutil.rmtree(proc_date)
                print(f"Cleared processed/crm/{proc}/{selected_date} for {reg.upper()}")

        # Clear processed crm combined date folder
        combined_date = dirs['combined_crm_dir'] / selected_date
        if combined_date.exists():
            shutil.rmtree(combined_date)
            print(f"Cleared processed/crm/combined/{selected_date} for {reg.upper()}")

        # Clear processed crm unmatched_shifted_deposits date folder
        unmatched_date = dirs['processed_unmatched_shifted_deposits_dir'] / selected_date
        if unmatched_date.exists():
            shutil.rmtree(unmatched_date)
            print(f"Cleared processed/crm/unmatched_shifted_deposits/{selected_date} for {reg.upper()}")

        # Clear processed processors processor date folders
        for proc in proc_list:
            proc_date = dirs['processed_processor_dir'] / proc / selected_date
            if proc_date.exists():
                shutil.rmtree(proc_date)
                print(f"Cleared processed/processors/{proc}/{selected_date} for {reg.upper()}")

        # Clear processed processors combined date folder
        combined_proc_date = dirs['processed_processor_dir'] / 'combined' / selected_date
        if combined_proc_date.exists():
            shutil.rmtree(combined_proc_date)
            print(f"Cleared processed/processors/combined/{selected_date} for {reg.upper()}")

        # Extra for row: zotapay_paymentasia
        if reg == 'row':
            zota_pa_date = dirs['processed_processor_dir'] / 'zotapay_paymentasia' / selected_date
            if zota_pa_date.exists():
                shutil.rmtree(zota_pa_date)
                print(f"Cleared processed/processors/zotapay_paymentasia/{selected_date} for {reg.upper()}")

        # Remove crm file with date
        crm_file = dirs['crm_dir'] / f"crm_{selected_date}.xlsx"
        if crm_file.exists():
            os.remove(crm_file)
            print(f"Removed {crm_file} for {reg.upper()}")

        # Remove processor files with date
        for proc in proc_list:
            for ext in ['xlsx', 'csv', 'xls']:
                p_file = dirs['processor_dir'] / f"{proc}_{selected_date}.{ext}"
                if p_file.exists():
                    os.remove(p_file)
                    print(f"Removed {p_file} for {reg.upper()}")

    def reset_attachments(self):
        if self.crm_file and os.path.exists(self.crm_file):
            os.remove(self.crm_file)
        self.crm_file = None

        for file_path in self.processor_files:
            if os.path.exists(file_path):
                os.remove(file_path)
        self.processor_files = []

        for file in RAW_ATTACHED_FILES.glob("*.*"):
            if file.is_file() and file.name != ".gitkeep":
                file.unlink()

        self.moved_files.clear()

        self.update_upload_button()

    def reset_fields(self):
        for _, (input_field, calc_label) in self.rate_inputs.items():
            input_field.clear()
            calc_label.setText("0.0000")

        today = QDate.currentDate()
        yesterday = today.addDays(-1)
        if today.dayOfWeek() == 1:  # Monday (Qt: 1=Mon)
            yesterday = today.addDays(-3)  # Last Friday
        date_str = yesterday.toString("dd/MM/yyyy")
        self.date_lineedit.setText(date_str)
        self.valid_date_str = date_str
        self.calendar.setSelectedDate(yesterday)
        self._reset_shift_time()

        if self.crm_file and os.path.exists(self.crm_file):
            os.remove(self.crm_file)
        self.crm_file = None

        for file_path in self.processor_files:
            if os.path.exists(file_path):
                os.remove(file_path)
        self.processor_files = []

        self.process_btn.setEnabled(False)

        for file in RAW_ATTACHED_FILES.glob("*.*"):
            if file.is_file() and file.name != ".gitkeep":
                file.unlink()

        self.moved_files.clear()

        self.upload_btn.setText("📁 Attach Files Here")
        self.upload_btn.setStyleSheet("")

        self.show_info("Reset", "All fields and attachments have been reset.")

    def open_second_window(self):
        print("Debug: Creating SecondWindow")
        selected_date = QDate.fromString(self.date_lineedit.text(), "dd/MM/yyyy").toString("yyyy-MM-dd")
        self.second_window = SecondWindow(selected_date)
        self.second_window.show()
        print("Debug: SecondWindow shown")
        self.close()


if __name__ == "__main__":
    app = QApplication(sys.argv)
    window = ReconciliationWindow()
    window.show()
    sys.exit(app.exec_())