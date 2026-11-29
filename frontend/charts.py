"""Charts for the stored query results. Each is chosen by the columns a result has."""

from decimal import Decimal

import altair as alt
import pandas as pd

INK, MUTED, GRID = "#14203A", "#52607A", "#E2E7F0"
STATUS_CLASSES = ["2xx success", "3xx redirect", "4xx client error", "5xx server error", "Other"]
STATUS_COLORS = ["#2456B8", "#12A594", "#E4670E", "#9B2D86", "#6B7488"]
HEAT_COLORS = ["#EC9A66", "#D9620F", "#9E3F0A", "#5F2404"]
TOP_LIMIT = 20


def _frame(rows):
    return pd.DataFrame([{key: float(value) if isinstance(value, Decimal) else value
                          for key, value in row.items()} for row in rows])


def _styled(chart, height):
    return (chart.properties(height=height, width="container")
            .configure(font="B612", background="#FFFFFF")
            .configure_view(stroke=None)
            .configure_axis(labelColor=MUTED, titleColor=MUTED, titleFontWeight="normal", gridColor=GRID,
                            domainColor=GRID, tickColor=GRID, labelFontSize=11, titleFontSize=11)
            .configure_legend(labelColor=INK, orient="top", title=None, labelFontSize=11))


def _dates(frame):
    # A time with no zone is read as local, so dates do not shift by a day in the browser.
    frame["day"] = frame["log_date"].map(lambda value: f"{str(value)[:10]}T00:00:00")
    return frame


def _daily_status(frame):
    frame = _dates(frame)
    names = {2: STATUS_CLASSES[0], 3: STATUS_CLASSES[1], 4: STATUS_CLASSES[2], 5: STATUS_CLASSES[3]}
    frame["status_class"] = frame["status_code"].map(lambda code: names.get(int(code) // 100, STATUS_CLASSES[4]))
    grouped = frame.groupby(["day", "status_class"], as_index=False)["request_count"].sum()
    grouped["order"] = grouped["status_class"].map(STATUS_CLASSES.index)
    present = [name for name in STATUS_CLASSES if name in set(grouped["status_class"])]
    chart = alt.Chart(grouped).mark_bar(stroke="#FFFFFF", strokeWidth=0.5).encode(
        x=alt.X("yearmonthdate(day):T", title=None, axis=alt.Axis(format="%d %b", grid=False)),
        y=alt.Y("request_count:Q", title="Requests", axis=alt.Axis(format="~s")),
        color=alt.Color("status_class:N", legend=alt.Legend(columns=2), scale=alt.Scale(
            domain=present, range=[STATUS_COLORS[STATUS_CLASSES.index(name)] for name in present])),
        order=alt.Order("order:Q"),
        tooltip=[alt.Tooltip("yearmonthdate(day):T", title="Date", format="%d %b %Y"),
                 alt.Tooltip("status_class:N", title="Status class"),
                 alt.Tooltip("request_count:Q", title="Requests", format=",")],
    )
    return "Requests per day by HTTP status class", _styled(chart, 290)


def _top_resources(frame):
    frame = frame.sort_values("rank").head(TOP_LIMIT)
    chart = alt.Chart(frame).mark_bar(color=STATUS_COLORS[0], cornerRadiusEnd=3).encode(
        x=alt.X("request_count:Q", title="Requests", axis=alt.Axis(format="~s", tickCount=6)),
        y=alt.Y("resource_path:N", title=None, sort=alt.EncodingSortField("rank", order="ascending"),
                axis=alt.Axis(labelLimit=230, labelColor=INK)),
        tooltip=[alt.Tooltip("resource_path:N", title="Resource path"),
                 alt.Tooltip("request_count:Q", title="Requests", format=","),
                 alt.Tooltip("total_bytes:Q", title="Total bytes", format=",")],
    )
    return f"Requests for the top {len(frame)} resources", _styled(chart, max(80, 24 * len(frame)))


def _hourly_errors(frame):
    frame = _dates(frame)
    chart = alt.Chart(frame).mark_rect().encode(
        x=alt.X("yearmonthdate(day):T", title=None, axis=alt.Axis(format="%d %b", grid=False)),
        y=alt.Y("log_hour:O", title="Hour of day", scale=alt.Scale(domain=list(range(24))),
                axis=alt.Axis(values=list(range(0, 24, 3)))),
        color=alt.Color("error_rate:Q", scale=alt.Scale(range=HEAT_COLORS, zero=True),
                        legend=alt.Legend(title="Error rate", format=".1%", gradientLength=220)),
        tooltip=[alt.Tooltip("yearmonthdate(day):T", title="Date", format="%d %b %Y"),
                 alt.Tooltip("log_hour:O", title="Hour"),
                 alt.Tooltip("error_rate:Q", title="Error rate", format=".3%"),
                 alt.Tooltip("error_request_count:Q", title="Errors", format=","),
                 alt.Tooltip("total_request_count:Q", title="Requests", format=",")],
    )
    return "Error rate by date and hour. Blank cells have no result row.", _styled(chart, 360)


# (columns required, columns that identify one mark, builder)
CHARTS = (
    ({"log_date", "log_hour", "error_rate", "error_request_count", "total_request_count"},
     ["log_date", "log_hour"], _hourly_errors),
    ({"log_date", "status_code", "request_count"}, ["log_date", "status_code"], _daily_status),
    ({"rank", "resource_path", "request_count", "total_bytes"}, ["resource_path"], _top_resources),
)


def result_chart(rows):
    """Return (title, chart), or None when the rows cannot be drawn without merging them."""
    if not rows:
        return None
    frame = _frame(rows)
    for required, key, build in CHARTS:
        if required <= set(frame.columns):
            return None if frame.duplicated(key).any() else build(frame)
    return None
