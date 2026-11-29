"""Optional stage events for the live execution trace."""

import json
import os
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

PROGRESS_ENV = "NASA_ETL_PROGRESS_FILE"


class Progress:
    def __init__(self, path=None):
        self.path = Path(path) if path else None

    @classmethod
    def from_env(cls):
        return cls(os.getenv(PROGRESS_ENV))

    def emit(self, event, *, at=None, **fields):
        if self.path is None:
            return
        row = {"event": event, "at": time.perf_counter() if at is None else at, **fields}
        try:
            with self.path.open("a", encoding="utf-8") as stream:
                stream.write(json.dumps(row, ensure_ascii=True) + "\n")
        except OSError:
            # The trace is diagnostic. A filesystem error must not change run status.
            pass

    @contextmanager
    def stage(self, phase, label, *, batch_id=None):
        if self.path is None:
            yield
            return
        span = uuid.uuid4().hex
        self.emit("start", span=span, phase=phase, label=label, batch_id=batch_id)
        try:
            yield
        except BaseException:
            self.emit("end", span=span, failed=True)
            raise
        else:
            self.emit("end", span=span, failed=False)
