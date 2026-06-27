"""Render TASK.md → TASK.pdf as a polished Hebrew RTL document.

Uses Python-markdown for HTML conversion + WeasyPrint for PDF rendering with
a print-quality RTL stylesheet (Heebo-like system Hebrew font, syntax-highlighted
code blocks, banded tables, cover page).
"""
from __future__ import annotations

import re
from pathlib import Path

import markdown
from weasyprint import HTML, CSS
from weasyprint.text.fonts import FontConfiguration

ROOT = Path(__file__).resolve().parents[1]
SRC_MD = ROOT / "TASK.md"
OUT_PDF = ROOT / "TASK.pdf"


CSS_STR = r"""
@page {
    size: A4;
    margin: 18mm 16mm 22mm 16mm;

    @bottom-center {
        content: "עמוד " counter(page) " מתוך " counter(pages);
        font-family: "Arial Hebrew", "SF Hebrew", "Heebo", sans-serif;
        font-size: 9pt;
        color: #6b7280;
    }
    @top-right {
        content: "משימת PySpark – צי הרכב בישראל";
        font-family: "Arial Hebrew", "SF Hebrew", "Heebo", sans-serif;
        font-size: 9pt;
        color: #9ca3af;
    }
}

@page :first {
    @top-right { content: none; }
    @bottom-center { content: none; }
    margin: 0;
}

* { box-sizing: border-box; }

html {
    direction: rtl;
}

body {
    font-family: "Arial Hebrew", "SF Hebrew", "Heebo", "New Peninim MT", sans-serif;
    font-size: 11pt;
    line-height: 1.65;
    color: #1f2937;
    direction: rtl;
    text-align: right;
}

/* ---------- Cover ---------- */
.cover {
    page: cover;
    height: 100vh;
    background: linear-gradient(135deg, #0f172a 0%, #1e3a8a 50%, #3730a3 100%);
    color: white;
    padding: 40mm 20mm;
    display: flex;
    flex-direction: column;
    justify-content: center;
    page-break-after: always;
    direction: rtl;
    text-align: right;
}
.cover .eyebrow {
    font-size: 11pt;
    letter-spacing: 4pt;
    color: #93c5fd;
    text-transform: uppercase;
    margin-bottom: 8mm;
}
.cover h1 {
    font-size: 44pt;
    line-height: 1.1;
    margin: 0 0 12mm 0;
    color: white;
    border: none;
}
.cover .subtitle {
    font-size: 16pt;
    color: #cbd5e1;
    margin-bottom: 18mm;
}
.cover .meta-grid {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 6mm;
    margin-top: 8mm;
}
.cover .meta-card {
    background: rgba(255,255,255,0.08);
    border: 1px solid rgba(255,255,255,0.18);
    border-radius: 6pt;
    padding: 6mm 7mm;
}
.cover .meta-card .label {
    font-size: 9pt;
    color: #93c5fd;
    letter-spacing: 2pt;
    text-transform: uppercase;
    margin-bottom: 2mm;
}
.cover .meta-card .value {
    font-size: 14pt;
    color: white;
    font-weight: 600;
}
.cover .footer {
    position: absolute;
    bottom: 18mm;
    right: 20mm;
    left: 20mm;
    font-size: 9pt;
    color: #94a3b8;
    border-top: 1px solid rgba(255,255,255,0.15);
    padding-top: 5mm;
    display: flex;
    justify-content: space-between;
}

/* ---------- Headings ---------- */
h1 {
    font-size: 22pt;
    color: #0f172a;
    border-bottom: 3px solid #1e3a8a;
    padding-bottom: 4pt;
    margin: 20pt 0 12pt 0;
    page-break-after: avoid;
}
h2 {
    font-size: 17pt;
    color: #1e3a8a;
    margin: 22pt 0 10pt 0;
    padding-right: 10pt;
    border-right: 5px solid #1e3a8a;
    page-break-after: avoid;
}
h3 {
    font-size: 13.5pt;
    color: #1e40af;
    margin: 16pt 0 8pt 0;
    page-break-after: avoid;
}
h4 {
    font-size: 12pt;
    color: #312e81;
    margin: 12pt 0 6pt 0;
    page-break-after: avoid;
}

/* ---------- Paragraphs / Lists ---------- */
p { margin: 6pt 0; }
ul, ol {
    padding-right: 22pt;
    padding-left: 0;
    margin: 6pt 0;
}
li { margin: 3pt 0; }

strong { color: #0f172a; font-weight: 700; }
em { color: #4338ca; font-style: italic; }

hr {
    border: 0;
    border-top: 1px dashed #cbd5e1;
    margin: 18pt 0;
}

/* ---------- Tables ---------- */
table {
    width: 100%;
    border-collapse: collapse;
    margin: 10pt 0 14pt 0;
    font-size: 10pt;
    page-break-inside: avoid;
    direction: rtl;
}
thead {
    background: #1e3a8a;
    color: white;
}
thead th {
    padding: 8pt 10pt;
    text-align: right;
    font-weight: 600;
    font-size: 10.5pt;
    border-left: 1px solid rgba(255,255,255,0.2);
}
tbody td {
    padding: 7pt 10pt;
    border-bottom: 1px solid #e5e7eb;
    border-left: 1px solid #f1f5f9;
    text-align: right;
}
tbody tr:nth-child(even) { background: #f8fafc; }
tbody tr:hover { background: #eef2ff; }
table code {
    background: #f1f5f9;
    color: #0f172a;
    padding: 1pt 4pt;
    border-radius: 3pt;
    font-size: 9.5pt;
}

/* ---------- Code ---------- */
code {
    font-family: "SF Mono", "Menlo", "Courier New", monospace;
    background: #f1f5f9;
    color: #be185d;
    padding: 1pt 5pt;
    border-radius: 3pt;
    font-size: 9.5pt;
    direction: ltr;
    unicode-bidi: embed;
    display: inline-block;
}
pre {
    background: #0f172a;
    color: #e2e8f0;
    padding: 10pt 14pt;
    border-radius: 6pt;
    direction: ltr;
    unicode-bidi: embed;
    text-align: left;
    font-family: "SF Mono", "Menlo", "Courier New", monospace;
    font-size: 9.5pt;
    line-height: 1.55;
    overflow-x: auto;
    page-break-inside: avoid;
    margin: 8pt 0;
    border-right: 4px solid #6366f1;
}
pre code {
    background: transparent;
    color: inherit;
    padding: 0;
    font-size: inherit;
    display: block;
}

/* ---------- Blockquotes ---------- */
blockquote {
    background: #fef3c7;
    border-right: 4px solid #f59e0b;
    padding: 8pt 12pt;
    margin: 10pt 0;
    border-radius: 4pt;
    color: #78350f;
    font-size: 10.5pt;
    page-break-inside: avoid;
}
blockquote p { margin: 3pt 0; }
blockquote strong { color: #92400e; }
blockquote code {
    background: rgba(120, 53, 15, 0.08);
    color: #78350f;
}

/* ---------- Section badges ---------- */
.phase-badge {
    display: inline-block;
    background: #1e3a8a;
    color: white;
    padding: 2pt 8pt;
    border-radius: 12pt;
    font-size: 9pt;
    margin-right: 6pt;
}

/* TOC */
.toc {
    background: #f8fafc;
    border: 1px solid #e2e8f0;
    border-radius: 6pt;
    padding: 10mm 12mm;
    margin: 0 0 14pt 0;
    page-break-after: always;
}
.toc h2 {
    margin-top: 0;
    border: none;
    padding-right: 0;
    color: #0f172a;
}
.toc ol { padding-right: 18pt; counter-reset: toc-counter; list-style: none; }
.toc ol li {
    counter-increment: toc-counter;
    margin: 4pt 0;
    font-size: 11.5pt;
}
.toc ol li::before {
    content: counter(toc-counter) ". ";
    color: #1e3a8a;
    font-weight: 700;
}
.toc a {
    color: #1f2937;
    text-decoration: none;
}

/* Pygments syntax highlighting (light overrides for dark bg) */
.codehilite .k, .codehilite .kd, .codehilite .kn { color: #c084fc; }   /* keyword */
.codehilite .s, .codehilite .s1, .codehilite .s2 { color: #86efac; }   /* string */
.codehilite .c, .codehilite .c1 { color: #94a3b8; font-style: italic;} /* comment */
.codehilite .nb { color: #fbbf24; }                                    /* builtin */
.codehilite .mi, .codehilite .mf { color: #fb923c; }                   /* number */
.codehilite .nf { color: #60a5fa; }                                    /* function */
.codehilite .o { color: #f472b6; }                                     /* operator */
"""


COVER_HTML = """
<section class="cover">
  <div class="eyebrow">PROJECT BRIEF · TASK SHEET</div>
  <h1>משימת PySpark<br/>ניתוח צי הרכב בישראל</h1>
  <div class="subtitle">Batch Pipeline · Medallion Architecture · Bronze → Silver → Gold</div>

  <div class="meta-grid">
    <div class="meta-card">
      <div class="label">משך משוער</div>
      <div class="value">5–6 שעות</div>
    </div>
    <div class="meta-card">
      <div class="label">רמה</div>
      <div class="value">Intermediate</div>
    </div>
    <div class="meta-card">
      <div class="label">טכנולוגיות</div>
      <div class="value">Python 3.10+ · PySpark 3.5+</div>
    </div>
    <div class="meta-card">
      <div class="label">סוג פייפליין</div>
      <div class="value">Batch</div>
    </div>
  </div>

  <div class="footer">
    <span>נתונים: data.gov.il · משרד התחבורה</span>
    <span>de-pyspark</span>
  </div>
</section>
"""


def md_to_html(md_text: str) -> str:
    return markdown.markdown(
        md_text,
        extensions=[
            "tables",
            "fenced_code",
            "codehilite",
            "sane_lists",
            "attr_list",
        ],
        extension_configs={
            "codehilite": {"css_class": "codehilite", "guess_lang": False},
        },
    )


def strip_top_h1(md_text: str) -> str:
    """Remove the first H1 (replaced by the cover)."""
    return re.sub(r"^# .+?\n", "", md_text, count=1)


def main() -> None:
    md_text = SRC_MD.read_text(encoding="utf-8")
    md_text = strip_top_h1(md_text)
    body_html = md_to_html(md_text)

    full_html = f"""<!DOCTYPE html>
<html lang="he" dir="rtl">
<head><meta charset="utf-8"><title>TASK</title></head>
<body>
  {COVER_HTML}
  <main>
    {body_html}
  </main>
</body>
</html>"""

    font_config = FontConfiguration()
    css = CSS(string=CSS_STR, font_config=font_config)
    HTML(string=full_html, base_url=str(ROOT)).write_pdf(
        str(OUT_PDF), stylesheets=[css], font_config=font_config
    )
    size_kb = OUT_PDF.stat().st_size // 1024
    print(f"✓ wrote {OUT_PDF.relative_to(ROOT)} ({size_kb} KB)")


if __name__ == "__main__":
    main()
