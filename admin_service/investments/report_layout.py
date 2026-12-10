"""Literal, paginated project-report rendering; no official-template claims."""

from functools import lru_cache
from io import BytesIO
import json
import re

from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont, TTFError
from reportlab.pdfgen.canvas import Canvas


def unicode_font():
    name = "InvestmentUnicode"
    if name in pdfmetrics.getRegisteredFontNames():
        return name
    for path in ("C:/Windows/Fonts/arial.ttf", "C:/Windows/Fonts/tahoma.ttf",
                 "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf"):
        try:
            pdfmetrics.registerFont(TTFont(name, path))
            return name
        except (OSError, ValueError, pdfmetrics.FontError, TTFError):
            continue
    raise RuntimeError("unicode_font_unavailable")


def literal(value):
    if value is None or value == "":
        return "Невизначено — потрібні дані"
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, sort_keys=True)
    return str(value)


def detail_rows(code, value, label=""):
    """One scalar per row avoids an unbreakable JSON cell on long histories."""
    if isinstance(value, dict):
        for key, item in sorted(value.items()):
            yield from detail_rows(code, item, f"{label}.{key}" if label else str(key))
    elif isinstance(value, (list, tuple)):
        for index, item in enumerate(value, 1):
            yield from detail_rows(code, item, f"{label}[{index}]")
    else:
        yield code, label, literal(value)


def render_pdf(title, form_id, rows, year):
    font = unicode_font()
    output = BytesIO()
    canvas = Canvas(output, pagesize=A4, invariant=1, pageCompression=1)
    canvas.setTitle(str(title))
    left, bottom, top = 28, 32, A4[1] - 25
    widths = (55, 190, 275)
    size, leading, padding = 7.5, 10, 3
    y, page = top, 1
    page_text = grid = None
    grid_top = grid_bottom = None

    @lru_cache(maxsize=8192)
    def wrapped(text, width, font_size=size):
        """Measure literal glyphs; no markup, truncation or giant table layout."""
        lines = []
        for physical in text.split("\n"):
            if not physical:
                lines.append("")
            while physical:
                if len(physical) <= int(width * 2) and pdfmetrics.stringWidth(physical, font, font_size) <= width:
                    lines.append(physical)
                    break
                low, high = 1, min(len(physical), int(width * 2))
                fit = 0
                while low <= high:
                    middle = (low + high) // 2
                    if pdfmetrics.stringWidth(physical[:middle], font, font_size) <= width:
                        fit, low = middle, middle + 1
                    else:
                        high = middle - 1
                if not fit:
                    raise ValueError("glyph_exceeds_report_column")
                if fit < len(physical):
                    boundary = physical.rfind(" ", 0, fit + 1)
                    if boundary > fit // 2:
                        fit = boundary + 1
                lines.append(physical[:fit])
                physical = physical[fit:]
        return tuple(lines)

    def finish_page():
        nonlocal page_text, grid, grid_top, grid_bottom
        if page_text is not None:
            canvas.drawText(page_text)
            x = left
            for width in (*widths, 0):
                grid.moveTo(x, grid_top)
                grid.lineTo(x, grid_bottom)
                x += width
            canvas.setStrokeColor(colors.grey)
            canvas.setLineWidth(.3)
            canvas.drawPath(grid, stroke=1, fill=0)
        canvas.setFont(font, 7)
        canvas.drawString(left, 15, f"ПРОЄКТ · {year} · сторінка {page}")
        canvas.showPage()
        page_text = grid = None
        grid_top = grid_bottom = None

    header = None

    def draw_row(row, *, shaded=False):
        nonlocal y, page, page_text, grid, grid_top, grid_bottom
        cells = [wrapped(literal(cell), width - padding * 2) for cell, width in zip(row, widths)]
        total = max(map(len, cells))
        offset = 0
        while offset < total:
            capacity = int((y - bottom - padding * 2) // leading)
            if capacity < 1:
                finish_page()
                page += 1
                y = top
                if header is not None and row is not header:
                    draw_row(header, shaded=True)
                capacity = int((y - bottom - padding * 2) // leading)
            count = min(capacity, total - offset)
            height = count * leading + padding * 2
            if shaded:
                canvas.setFillColor(colors.HexColor("#dfe6ed"))
                canvas.rect(left, y - height, sum(widths), height, fill=1, stroke=0)
                canvas.setFillColor(colors.black)
            if page_text is None:
                page_text = canvas.beginText()
                page_text.setFont(font, size)
                page_text.setLeading(leading)
                grid = canvas.beginPath()
                grid_top = y
                grid.moveTo(left, y)
                grid.lineTo(left + sum(widths), y)
            x = left
            for lines, width in zip(cells, widths):
                visible = lines[offset:offset + count]
                if visible:
                    page_text.setTextOrigin(x + padding, y - padding - size)
                    for line in visible:
                        page_text.textLine(line)
                x += width
            y -= height
            grid_bottom = y
            grid.moveTo(left, y)
            grid.lineTo(left + sum(widths), y)
            offset += count

    for text, font_size in ((str(title), 13),
                            (f"Форма {form_id} · ПРОЄКТ заповнення · звітний рік {year}", size),
                            ("УВАГА: це ПРОЄКТ. Не є офіційним бланком, не є податковою декларацією, "
                             "не підписана КЕП, не подана та не підтверджує прийняття.", size)):
        for line in wrapped(text, sum(widths), font_size):
            if y - font_size - 4 < bottom:
                finish_page()
                page += 1
                y = top
            canvas.setFont(font, font_size)
            y -= font_size + 4
            canvas.drawString(left, y, line)
    y -= 8
    iterator = iter(rows)
    header = next(iterator, None)
    if header is not None:
        draw_row(header, shaded=True)
        # Each original path remains explicit once per group. Repeating a UUID and
        # the same long parent label for every scalar otherwise wastes pages and
        # CPU. All relative field paths and literal values are still rendered.
        current_group = None
        for row in iterator:
            match = re.match(r"^(.+?\[\d+\]|[^.]+\.[^.]+)\.(.+)$", str(row[1]))
            if match:
                prefix, field = match.groups()
                if prefix != current_group:
                    draw_row((row[0], "Група полів", prefix))
                    current_group = prefix
                row = (row[0], field, row[2])
            else:
                current_group = None
            draw_row(row)
    finish_page()
    canvas.save()
    return output.getvalue()
