"""Launch the controller and read its trace without blocking the UI."""

from __future__ import annotations

import json
import subprocess
import sys
import uuid
from dataclasses import dataclass, field
from threading import Thread

from controller.main import RUNS
from etl_common.config import REPO_ROOT
from etl_common.progress import Progress

TERMINAL = {"completed", "failed"}


def run_directory(run_id):
    return RUNS / str(uuid.UUID(str(run_id)))


def _watch(process, path):
    code = process.wait()
    trace = read_trace(path)
    if trace.status not in TERMINAL:
        Progress(path / "events.jsonl").emit(
            "failed", detail=f"Controller exited ({code}) before reporting a terminal status. See the controller log."
        )


def launch(pipeline, batch_size, inputs):
    for source in inputs:
        if not source.is_file():
            raise FileNotFoundError(f"Missing input file: {source}")
    run_id = str(uuid.uuid4())
    path = run_directory(run_id)
    path.mkdir(parents=True, exist_ok=False)
    trace_file = path / "events.jsonl"
    command = [sys.executable, "-u", "-m", "controller.main", "--pipeline", pipeline.lower(),
               "--batch-size", str(batch_size), "--run-id", run_id, "--progress-file", str(trace_file)]
    for source in inputs:
        command.extend(["--input", str(source)])
    Progress(trace_file).emit("queued", pipeline=pipeline, batch_size=batch_size,
                              inputs=[source.name for source in inputs])
    try:
        with (path / "controller.log").open("wb") as log:
            process = subprocess.Popen(command, cwd=REPO_ROOT, stdout=log, stderr=subprocess.STDOUT)
    except OSError as error:
        Progress(trace_file).emit("failed", detail=str(error))
        raise
    Thread(target=_watch, args=(process, path), daemon=True).start()
    return run_id


@dataclass
class Span:
    phase: str
    label: str
    start: float
    batch_id: int | None
    end: float | None = None
    failed: bool = False

    @property
    def title(self):
        return f"Batch {self.batch_id} · {self.label}" if self.batch_id is not None else self.label


@dataclass
class Trace:
    status: str = "missing"
    detail: str = ""
    metadata: dict = field(default_factory=dict)
    start: float | None = None
    stop: float | None = None
    terminal_at: float | None = None
    spans: list[Span] = field(default_factory=list)


def read_trace(path):
    trace = Trace()
    open_spans = {}
    try:
        stream = (path / "events.jsonl").open(encoding="utf-8")
    except FileNotFoundError:
        return trace
    with stream:
        for line in stream:
            if not line.endswith("\n"):
                break  # A writer may be appending this event now.
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            event = row["event"]
            if event == "queued":
                trace.status = "active"
                trace.metadata = row
            elif event == "clock_start":
                trace.start = row["at"]
            elif event == "clock_stop":
                trace.stop = row["at"]
            elif event in TERMINAL:
                trace.status = event
                trace.detail = row.get("detail", "")
                trace.terminal_at = row["at"]
            elif event == "start":
                span = Span(row["phase"], row["label"], row["at"], row.get("batch_id"))
                open_spans[row["span"]] = span
                trace.spans.append(span)
            elif event == "end" and row["span"] in open_spans:
                span = open_spans.pop(row["span"])
                span.end = row["at"]
                span.failed = row["failed"]
    return trace


def _tail(path, limit):
    try:
        with path.open("rb") as stream:
            size = stream.seek(0, 2)
            stream.seek(max(0, size - limit))
            return stream.read(limit).decode("utf-8", errors="replace")
    except FileNotFoundError:
        return ""


def log_tail(path, limit=12_000):
    controller = _tail(path / "controller.log", limit)
    adapter = _tail(path / "adapter.log", limit)
    return "\n\n".join(text for text in (controller, adapter) if text)
