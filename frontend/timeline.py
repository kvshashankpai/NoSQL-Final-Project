"""Render elapsed time lanes from measured start and end events."""

from html import escape
from math import floor, log10

LANE_LABELS = {
    "engine": "Adapter runtime",
    "read": "Read inputs",
    "parse": "Parse and clean",
    "aggregate": "Run queries",
    "process": "Parse and query in Pig",
    "hive_setup": "Set up Hive",
    "hive_etl": "Parse and query in Hive",
    "export": "Export results",
    "validate": "Validate output",
    "commit": "PostgreSQL commit",
}


def _tick_step(elapsed):
    """Smallest round step where four steps cover the run."""
    target = max(elapsed / 4, 0.25)
    magnitude = 10 ** floor(log10(target))
    return next(m * magnitude for m in (1, 2, 2.5, 3, 4, 5, 6, 8, 10) if m * magnitude >= target * (1 - 1e-9))


def _seconds(value):
    return "&lt;0.01 s" if 0 < value < 0.005 else f"{value:,.2f} s"


def timeline_html(trace, pipeline, now):
    phases = ["engine", "read"]
    if pipeline == "Pig":
        phases.append("process")
    elif pipeline == "Hive":
        phases.extend(["hive_setup", "hive_etl", "export"])
    else:
        phases.extend(["parse", "aggregate", "export"])
    phases.extend(["validate", "commit"])
    end = trace.stop or trace.terminal_at or now
    elapsed = max(0, end - trace.start) if trace.start is not None else 0
    step = _tick_step(elapsed) if elapsed else 0
    extent = step * 4 or 1
    ticks = "".join(f"<span>{i * step:,g} s</span>" for i in range(5)) if step else ""
    guides = "".join(f'<span class="etl-tick" style="left:{percent}%"></span>' for percent in (25, 50, 75))
    playhead = (f'<span class="etl-now" style="left:{min(elapsed / extent, 1):.5%}"></span>'
                if trace.status == "active" and elapsed else "")
    lanes = []
    for phase in phases:
        spans = [span for span in trace.spans if span.phase == phase]
        intervals = []
        total = 0.0
        has_active, has_failure = False, False
        if trace.start is not None:
            for span in spans:
                offset = max(0, span.start - trace.start)
                duration = max(0, min(span.end or end, end) - span.start)
                total += duration
                if span.failed or (span.end is None and trace.status == "failed"):
                    state = "failed"
                    has_failure = True
                elif span.end is None:
                    state = "active"
                    has_active = True
                else:
                    state = "done"
                tip = escape(f"{span.title}: {duration:.3f} s", quote=True)
                intervals.append(f'<span class="etl-interval {state}" style="left:{offset/extent:.5%};width:{duration/extent:.5%}" title="{tip}"></span>')
        pending = not spans and trace.status == "active"
        timing = _seconds(total) if spans else "Queued" if pending else "—"
        row_state = "is-failed" if has_failure else "is-active" if has_active else ""
        lane_label = LANE_LABELS[phase]
        accessibility_label = f"{lane_label}, {'failed' if has_failure else 'running'}" if row_state else lane_label
        # The state is written out so that it does not depend on colour.
        note = "<em>Failed</em>" if has_failure else "<em>Running</em>" if has_active else ""
        lanes.append(f'<tr class="etl-{phase} {row_state}">'
                     f'<th scope="row" aria-label="{accessibility_label}">{lane_label}{note}</th>'
                     f'<td><div class="etl-track">{guides}{"".join(intervals)}{playhead}</div></td>'
                     f'<td class="etl-duration {"etl-pending" if pending else ""}">{timing}</td></tr>')
    return f'''<div class="etl-chart" role="region" aria-label="Execution timeline" tabindex="0">
      <table aria-label="Execution stages on the elapsed time axis">
        <colgroup><col class="etl-stage-col"><col><col class="etl-time-col"></colgroup>
        <thead><tr><th scope="col">Stage</th><th scope="col" aria-label="Elapsed seconds">
          <div class="etl-axis">{ticks}</div></th><th scope="col">Duration</th></tr></thead>
        <tbody>{"".join(lanes)}</tbody>
      </table>
    </div>'''
