"""Run log: collects the REAL execution output of a run (engine messages plus whatever the selected
backend prints) with timestamps and levels. Nothing here is simulated: every entry is either written by
the engine or is a line printed by the backend runner / Hadoop / Pig / Hive while the run executes.
"""
import datetime as dt
import io
import re
import threading

LEVELS = ("INFO", "WARNING", "ERROR", "SUCCESS")
_TAG = re.compile(r"^\s*\[(INFO|WARNING|WARN|ERROR|SUCCESS)\]\s*", re.IGNORECASE)


class RunLog:
    """Thread-safe list of log entries. `listener(entry)` is called for every new entry (live streaming)."""

    def __init__(self, listener=None):
        self.entries = []
        self.listener = listener
        self._lock = threading.Lock()

    def log(self, level, message):
        entry = {"ts": dt.datetime.now(), "level": level, "message": message}
        with self._lock:
            self.entries.append(entry)
        if self.listener is not None:
            self.listener(entry)
        return entry

    def info(self, message):
        return self.log("INFO", message)

    def warning(self, message):
        return self.log("WARNING", message)

    def error(self, message):
        return self.log("ERROR", message)

    def success(self, message):
        return self.log("SUCCESS", message)

    def writer(self):
        """File-like object: redirect stdout to it and every printed line becomes a log entry."""
        return _LineWriter(self)

    def as_text(self):
        return "\n".join("%s [%s] %s" % (e["ts"].strftime("%Y-%m-%d %H:%M:%S.%f")[:-3], e["level"], e["message"])
                         for e in self.entries)


class _LineWriter(io.TextIOBase):
    def __init__(self, runlog):
        self._runlog = runlog
        self._buffer = ""

    def writable(self):
        return True

    def write(self, text):
        self._buffer += text
        while "\n" in self._buffer:
            line, self._buffer = self._buffer.split("\n", 1)
            self._emit(line)
        return len(text)

    def flush(self):
        pass   # only complete lines become entries

    def close_and_flush(self):
        if self._buffer.strip():
            self._emit(self._buffer)
        self._buffer = ""

    def _emit(self, line):
        line = line.strip()
        if not line:
            return
        level = "INFO"
        tag = _TAG.match(line)
        if tag:
            level = {"WARN": "WARNING"}.get(tag.group(1).upper(), tag.group(1).upper())
            line = line[tag.end():]
        elif re.search(r"\bERROR\b|\bFATAL\b", line):
            level = "ERROR"
        elif re.search(r"\bWARN(ING)?\b", line):
            level = "WARNING"
        self._runlog.log(level, line)
