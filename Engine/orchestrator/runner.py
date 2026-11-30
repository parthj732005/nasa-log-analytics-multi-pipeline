"""Strategy + Factory: the orchestrator only talks to this interface."""
from abc import ABC, abstractmethod

import sys
from pathlib import Path

PIPELINES = ("mongodb", "mapreduce", "pig", "hive")
# INTEGRATION: all four backends are wired into this one engine.
IMPLEMENTED_PIPELINES = PIPELINES

# INTEGRATION: the copied Hive / MapReduce / Pig packages keep their original import names
# (nasa_hive, nasa_mapreduce, nasa_pig); their folders are put on sys.path instead of being pip-installed.
BACKENDS_DIR = Path(__file__).resolve().parent.parent / "backends"
for _name in ("hive", "mapreduce", "pig"):
    _p = str(BACKENDS_DIR / _name)
    if _p not in sys.path:
        sys.path.insert(0, _p)
QUERY_NAMES = ("q1_daily_traffic", "q2_top_resources", "q3_hourly_errors")


class PipelineRunner(ABC):
    name = "abstract"

    def __init__(self, cfg, batch_size):
        self.cfg = cfg
        self.batch_size = batch_size

    @abstractmethod
    def prepare(self):
        """Connect / reset working state. NOT timed."""

    @abstractmethod
    def load_input(self, files):
        """Hand the unchanged raw lines to the backend (Jul95 then Aug95).
        Returns the number of lines read."""

    @abstractmethod
    def parse_and_batch(self):
        """Parse inside the backend and return per-batch statistics:
        [{'batch_id', 'record_count', 'malformed_count'}, ...]."""

    @abstractmethod
    def run_query(self, query_name):
        """Return the rows of one mandatory query as a list of dicts
        (exact output columns of the assignment)."""

    cancel_requested = False

    def cancel(self):
        """INTEGRATION: stop the work that is running right now, as fast as the backend allows.
        Called repeatedly from the engine's watcher thread (not the thread that runs the stage) until the
        stage has stopped, so it must be safe to call at any time. The default only sets the flag that
        long Python loops check; every backend overrides it to stop its own running job."""
        self.cancel_requested = True

    def close(self):
        """Release connections."""


class PipelineFactory:
    @staticmethod
    def create(name, cfg, batch_size):
        if name == "mongodb":
            from pipelines.mongodb.runner import MongoRunner
            return MongoRunner(cfg, batch_size)
        if name == "mapreduce":
            from nasa_mapreduce.runner import MapReduceRunner
            return MapReduceRunner(cfg, batch_size)
        if name == "pig":
            from nasa_pig.runner import PigRunner
            return PigRunner(cfg, batch_size)
        if name == "hive":
            from nasa_hive.runner import HiveRunner
            return HiveRunner(cfg, batch_size)
        raise ValueError("unknown pipeline '%s'" % name)
