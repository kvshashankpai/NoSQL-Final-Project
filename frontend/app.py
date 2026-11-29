"""Streamlit interface for NASA log analytics."""

import sys
import time
from decimal import Decimal
from html import escape
from pathlib import Path

import streamlit as st
from psycopg import Error as PostgreSQLError

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from controller.main import BATCH_CHOICES
from etl_common.config import default_batch_size, default_input_files, load_config, load_dotenv
from frontend.charts import result_chart
from frontend.runner import Trace, launch, log_tail, read_trace, run_directory
from frontend.theme import masthead_html, stylesheet
from frontend.timeline import timeline_html
from reporting import postgres

DB_ERRORS = (RuntimeError, PostgreSQLError)
COLUMN_LABELS = {
    "log_date": "Date", "log_hour": "Hour", "status_code": "HTTP status",
    "request_count": "Requests", "total_bytes": "Total bytes", "resource_path": "Resource path",
    "rank": "Rank", "distinct_host_count": "Distinct hosts", "error_request_count": "Errors",
    "total_request_count": "Requests", "error_rate": "Error rate", "distinct_error_hosts": "Distinct error hosts",
}
COUNT_COLUMNS = ("Requests", "Total bytes", "Distinct hosts", "Errors", "Distinct error hosts")


def run_setup(config, busy):
    """Draw the run controls and return the selected pipeline and input files."""
    st.html('<h2 class="etl-panel-title">New run</h2>')
    adapters = {adapter["name"]: adapter for adapter in config["pipelines"]["adapters"]}
    names = [name for name in ("MapReduce", "MongoDB", "Pig", "Hive") if name in adapters]
    names.extend(name for name in adapters if name not in names)
    with st.container(key="setup-row"):
        pipeline_column, data_column, size_column, button_column = st.columns(
            [4, 3, 2, 1.6], vertical_alignment="top")
    pipeline = pipeline_column.radio(
        "Pipeline", names, horizontal=True, disabled=busy, key="pipeline",
        format_func=lambda name: name if adapters[name]["launcher"] else f"{name} (unavailable)")
    data = data_column.selectbox("Dataset", ["NASA logs, July and August 1995", "Query fixture"],
                                 disabled=busy, key="dataset")
    fixture = data == "Query fixture"
    inputs = [ROOT / "tests/fixtures/query/input/query.log"] if fixture else default_input_files(config)
    sizes = ["Fixture size", *BATCH_CHOICES, "Custom"] if fixture else [*BATCH_CHOICES, "Custom"]
    default = "Fixture size" if fixture else default_batch_size(config)
    if default not in sizes:
        sizes.insert(0, default)
    with size_column:
        choice = st.selectbox("Records per batch", sizes, index=sizes.index(default), disabled=busy,
                              key=f"size-{fixture}",
                              format_func=lambda size: f"{size:,}" if isinstance(size, int) else size)
        if choice == "Custom":
            batch_size = st.number_input("Custom records per batch", min_value=1, max_value=2**53-1,
                                         value=100_000, step=1, disabled=busy)
        else:
            batch_size = 3 if choice == "Fixture size" else choice
    missing = [path.name for path in inputs if not path.is_file()]
    launcher = adapters[pipeline]["launcher"]
    with button_column, st.container(key="run-button"):
        clicked = st.button("Run pipeline", type="primary", width="stretch",
                            disabled=busy or bool(missing) or not launcher)
    files = ", then ".join(f"<code>{escape(path.name)}</code>" for path in inputs)
    note = " Fixture batches hold 3 records." if fixture else ""
    st.html(f'<p class="etl-inputs">Reads {files}.{note}</p>')
    if missing:
        st.warning("Missing input files. Place the NASA logs in `data/raw` or select the query fixture.")
    if not launcher:
        st.info(f"{pipeline} has no configured launcher.")
    if clicked:
        try:
            run_id = launch(pipeline, int(batch_size), inputs)
        except OSError as error:
            st.error(f"Could not start the controller. {error}")
        else:
            st.query_params["run"] = run_id
            st.rerun()
    return pipeline, inputs


def trace_panel(path, trace):
    if trace.status == "missing":
        st.html('<h2 class="etl-panel-title">Execution trace</h2>')
        st.caption(f"Run ID `{path.name}`")
        st.info("This run has no live trace. Stored phase timings are available with its PostgreSQL results when recorded.")
        return
    now = time.perf_counter()
    current = next((span for span in reversed(trace.spans) if span.end is None), None)
    elapsed_to = trace.stop or trace.terminal_at or now
    elapsed = max(0, elapsed_to - trace.start) if trace.start is not None else None
    if trace.status == "failed":
        status, message = "Failed", "The controller stopped before completing the run."
    elif trace.status == "completed":
        status, message = "Complete", "Results committed to PostgreSQL"
    elif trace.stop is not None:
        status, message = "Finalizing", "Recording elapsed time and completion status"
    elif trace.start is None:
        status, message = "Preparing", "Verifying input files and registering the run"
    else:
        status, message = "Running", current.title if current else "Starting the adapter"

    pipeline = trace.metadata.get("pipeline", "Pipeline")
    batch_size = trace.metadata.get("batch_size", 0)
    clock = f"{elapsed:,.2f}<small>s</small>" if elapsed is not None else "—"
    st.html(f'''<div class="etl-console {trace.status}">
      <div class="etl-console-run">
        <h2>Execution trace</h2>
        <p class="etl-run-settings">{escape(pipeline)}, {batch_size:,} records per batch</p>
        <p class="etl-status" role="status">
          <span class="etl-status-chip {trace.status}">{status}</span><span>{escape(message)}</span></p>
      </div>
      <div class="etl-run-clock"><span>Elapsed time</span><strong>{clock}</strong>
        <code class="etl-run-id" title="Run ID">{escape(path.name)}</code></div>
    </div>''')
    if trace.status == "failed" and trace.detail:
        st.error(trace.detail)
    st.html(timeline_html(trace, pipeline, now))
    st.caption("Elapsed time includes reading the input files and ends at the PostgreSQL results commit. "
               "Adapter runtime includes its internal stages.")
    if trace.status == "failed":
        details_column = log_column = st.container()
    else:
        details_column, log_column = st.columns(2)
    with details_column.expander("Stage details"):
        details = []
        for span in trace.spans:
            end = span.end or trace.terminal_at or now
            status = "Failed" if span.failed else "Done" if span.end is not None else (
                "Interrupted" if trace.status == "failed" else "Running"
            )
            if span.phase == "prepare":
                starts = "Before clock"
            elif span.phase == "publish":
                starts = "After commit"
            else:
                starts = f"{span.start - trace.start:.2f} s"
            details.append({"Stage": span.title, "Start": starts, "Duration (s)": round(max(0, end-span.start), 3),
                            "Status": status})
        if details:
            st.dataframe(details, hide_index=True, width="stretch")
    with log_column.expander("Controller log", expanded=trace.status == "failed"):
        log = log_tail(path)
        if log:
            st.code(log, language="text")


def results_panel(run_id, status):
    st.html('<h2 class="etl-panel-title">PostgreSQL results</h2>')
    if status == "active":
        st.caption("Query results appear here after PostgreSQL records the run as complete.")
        return
    try:
        summary = postgres.run_summary(run_id)
    except DB_ERRORS as error:
        st.error(f"Could not read the run from PostgreSQL. {error}")
        return
    if summary is None or summary["status"] != "COMPLETED":
        if summary and summary["results_committed_at"] is not None:
            st.warning("Result rows committed. The run still needs its completion status before they can be displayed.")
        else:
            st.caption("PostgreSQL has no completed results for this run.")
        return

    total, malformed = summary["total_records"], summary["malformed_count"]
    average = summary["average_batch_size"]
    share = f"{malformed / total:.4%} of input" if total else ""
    figures = (
        ("Input records", f"{total:,}", ""),
        ("Batches", f"{summary['total_batches']:,}", ""),
        ("Average records per batch", f"{average:,.1f}" if average is not None else "—", ""),
        ("Malformed records", f"{malformed:,}", share),
    )
    st.html('<dl class="etl-figures">' + "".join(
        f"<div><dt>{label}</dt><dd>{value}<small>{note}</small></dd></div>"
        for label, value, note in figures) + "</dl>")
    if status != "completed":
        st.caption(f"{summary['pipeline_name']} run, {summary['batch_size']:,} configured records per batch, "
                   f"{summary['elapsed_seconds']:,.2f} s elapsed")
    with st.container(key="results-filters"):
        query_column, scope_column = st.columns([3, 2])
        query = query_column.radio("Query", list(postgres.QUERIES), horizontal=True, key=f"query-{run_id}")
        scope = scope_column.radio("Scope", ["Whole run", "One batch"], horizontal=True,
                                   disabled=not summary["total_batches"], key=f"scope-{run_id}")
        batch_id = None
        if scope == "One batch":
            batch_id = scope_column.number_input("Batch ID", min_value=1, max_value=summary["total_batches"], step=1,
                                                 key=f"batch-{run_id}")
    try:
        if batch_id is not None:
            batch = postgres.batch_summary(run_id, batch_id)
            if batch:
                st.caption(f"Batch {batch_id:,} has {batch['record_count']:,} input records, "
                           f"{batch['malformed_count']:,} of them malformed.")
        rows = postgres.result_rows(run_id, query, batch_id)
        timings = postgres.phase_timings(run_id)
    except DB_ERRORS as error:
        st.error(f"Could not read results from PostgreSQL. {error}")
        return

    if rows:
        drawn = result_chart(rows)
        if drawn:
            title, chart = drawn
            st.html(f'<h3 class="etl-chart-title">{escape(title)}</h3>')
            st.altair_chart(chart, theme=None)
        table = [{COLUMN_LABELS.get(key, key): float(value) if isinstance(value, Decimal) else value
                  for key, value in row.items()} for row in rows]
        st.caption(f"{len(rows):,} result rows")
        columns = {label: st.column_config.NumberColumn(label, format="localized")
                   for label in COUNT_COLUMNS if label in table[0]}
        columns["Error rate"] = st.column_config.NumberColumn("Error rate", format="%.9f")
        st.dataframe(table, hide_index=True, width="stretch", column_config=columns)
    else:
        st.info("This query returned zero rows for the selected scope.")
    if timings:
        with st.expander("Stored adapter timings"):
            st.dataframe(timings, hide_index=True, width="stretch", column_config={
                "phase": "Phase", "seconds": st.column_config.NumberColumn("Seconds", format="%.3f"),
            })


def run_history(busy):
    if busy:
        st.caption("Completed runs can be opened when the current run finishes.")
        return
    try:
        history = postgres.recent_runs()
    except DB_ERRORS as error:
        st.caption(f"PostgreSQL history unavailable. {error}")
        return
    if not history:
        st.caption("No completed runs in PostgreSQL yet.")
        return
    runs = {str(row["run_id"]): row for row in history}
    labels = {run_id: (f"{row['pipeline_name']}, {row['elapsed_seconds']:,.2f} s, "
                       f"{row['batch_size']:,} per batch, "
                       f"{row['completed_at'].astimezone():%d %b %Y %H:%M} ({run_id[:8]})")
              for run_id, row in runs.items()}
    with st.container(key="history-row"):
        select_column, button_column = st.columns([9, 1.6], vertical_alignment="bottom")
    previous = select_column.selectbox("Completed runs", list(runs), format_func=labels.__getitem__)
    if button_column.button("Open run", width="stretch"):
        st.query_params["run"] = previous
        st.rerun()


def main():
    st.set_page_config(page_title="NASA log analytics", layout="wide")
    st.html(stylesheet())
    load_dotenv()
    masthead = st.empty()
    path = None
    if "run" in st.query_params:
        try:
            path = run_directory(st.query_params["run"])
        except ValueError:
            st.query_params.pop("run")
            st.rerun()
    trace = read_trace(path) if path else None
    busy = trace is not None and trace.status == "active"
    with st.container(key="launch", border=True):
        pipeline, inputs = run_setup(load_config(), busy)
        run_history(busy)
    # Filled after the controls so it shows the first line of the selected dataset.
    masthead.html(masthead_html(inputs))

    @st.fragment(run_every=1.0 if busy else None)
    def run_view():
        if path is None:
            with st.container(key="execution-trace", border=True):
                st.html(f'''<h2 class="etl-panel-title">Stages in a {escape(pipeline)} run</h2>
                  <p class="etl-hint">Select <strong>Run pipeline</strong> to time each stage and see the results,
                  or open a completed run.</p>''')
                st.html(timeline_html(Trace(), pipeline, 0))
            return
        current = read_trace(path)
        if busy and current.status != "active":
            st.rerun()
        with st.container(key="execution-trace", border=True):
            trace_panel(path, current)
        with st.container(key="query-results", border=True):
            results_panel(path.name, current.status)

    run_view()


if __name__ == "__main__":
    main()
