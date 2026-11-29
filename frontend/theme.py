"""Page styling and the masthead."""

import re
from base64 import b64encode
from functools import lru_cache
from html import escape
from pathlib import Path

HERE = Path(__file__).resolve().parent
WEIGHTS = (400, 700)
LOG_LINE = re.compile(r'^(\S+) \S+ \S+ (\[[^\]]+\]) (".*") (\d{3}) (\d+|-)\s*$')
LOG_FIELDS = ("host", "time", "request", "status", "bytes")


@lru_cache(maxsize=1)
def _font_faces():
    """Inline the fonts so the page looks the same without network access."""
    faces = []
    for weight in WEIGHTS:
        source = HERE / "fonts" / f"b612-latin-{weight}-normal.woff2"
        data = b64encode(source.read_bytes()).decode("ascii")
        faces.append(f'@font-face{{font-family:"B612";font-weight:{weight};font-display:swap;'
                     f'src:url(data:font/woff2;base64,{data}) format("woff2")}}')
    return "".join(faces)


def stylesheet():
    return f"<style>{_font_faces()}{(HERE / 'style.css').read_text(encoding='utf-8')}</style>"


def _first_record(path):
    """Return the first line of an input file, with its fields labelled when it parses."""
    try:
        with path.open("rb") as stream:
            line = stream.readline(1_000).decode("latin-1").rstrip("\r\n")
    except OSError:
        return ""
    if not line:
        return ""
    match = LOG_LINE.match(line)
    if match:
        fields = "".join(f'<span class="etl-field {name}"><code>{escape(value)}</code><small>{name}</small></span>'
                         for name, value in zip(LOG_FIELDS, match.groups()))
    else:
        fields = f"<code>{escape(line)}</code>"
    return (f'<figure class="etl-record"><div class="etl-fields">{fields}</div>'
            f"<figcaption>First line of {escape(path.name)}</figcaption></figure>")


def masthead_html(inputs):
    record = _first_record(inputs[0]) if inputs else ""
    return f'''<header class="etl-masthead">
      <div class="etl-title"><h1>NASA log analytics</h1>
        <p>HTTP server logs, July and August 1995</p></div>
      {record}
    </header>'''
