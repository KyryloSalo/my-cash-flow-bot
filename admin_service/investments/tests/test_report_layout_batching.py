"""Bound PDF drawing work without dropping any scalar, path or Unicode value."""
from io import BytesIO
import unittest
from unittest.mock import patch

from pypdf import PdfReader
from reportlab.pdfgen.canvas import Canvas

from investments.report_layout import render_pdf


class BatchedReportLayoutTests(unittest.TestCase):
    def rows(self):
        return [("Код", "Показник", "Значення")] + [
            ("Т", f"Операції.ASSET-{index:04d}.amount",
             f"ROW-{index:04d} Україна <literal> {index}.123456789012345678 END-{index:04d}")
            for index in range(250)
        ]

    def test_text_objects_scale_with_pages_not_scalar_cells(self):
        calls = []
        original = Canvas.beginText

        def counted(canvas, *args, **kwargs):
            calls.append(1)
            return original(canvas, *args, **kwargs)

        with patch.object(Canvas, "beginText", counted):
            payload = render_pdf("Синтетичний розрахунок", "CALCULATION", self.rows(), 2025)
        pages = PdfReader(BytesIO(payload)).pages
        self.assertLessEqual(len(calls), len(pages) * 8 + 4,
                             "Per-cell text objects make 10k-event PDFs CPU-bound")

    def test_every_scalar_and_group_survives_page_batching(self):
        reader = PdfReader(BytesIO(render_pdf("Синтетичний розрахунок", "CALCULATION", self.rows(), 2025)))
        text = "\n".join(page.extract_text() or "" for page in reader.pages)
        for index in range(250):
            self.assertIn(f"ASSET-{index:04d}", text)
            self.assertIn(f"{index}.123456789012345678", text)
            self.assertIn(f"END-{index:04d}", text)
        self.assertIn("Україна <literal>", text)

    def test_continued_unicode_cell_keeps_its_tail_and_page_bounds(self):
        value = "довге українське поле <b>буквально</b> " * 500 + "КІНЕЦЬ-ДОВГОГО-ПОЛЯ"
        payload = render_pdf("Довге поле", "CALCULATION", [("Код", "Показник", "Значення"), ("Т", "note", value)], 2025)
        reader = PdfReader(BytesIO(payload))
        self.assertGreater(len(reader.pages), 1)
        text = "\n".join(page.extract_text() or "" for page in reader.pages)
        self.assertIn("КІНЕЦЬ-ДОВГОГО-ПОЛЯ", text)
        self.assertIn("<b>буквально</b>", text)
        for page in reader.pages:
            def checked(fragment, cm, tm, font, size):
                if fragment.strip():
                    self.assertGreaterEqual(tm[5], 4)
                    self.assertLessEqual(tm[5], float(page.mediabox.height) - 20)
            page.extract_text(visitor_text=checked)
