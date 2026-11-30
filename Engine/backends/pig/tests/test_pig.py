"""Run from the shared project root with RUN_PIG_TESTS=1 and the image built."""

import gzip
import os
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path

PROJECT = Path.cwd()
sys.path.insert(0, str(PROJECT / "tests"))
from reference_oracle import _lines, compute, parse_line  # noqa: E402

from orchestrator.runner import QUERY_NAMES, PipelineFactory  # noqa: E402

FIXTURE = PROJECT / "tests" / "fixtures" / "edge_cases.log"
STRUCTURED_COLUMNS = (
    ("batch_id", int), ("host", str), ("timestamp", str), ("log_date", str), ("log_hour", int),
    ("http_method", str), ("resource_path", str), ("protocol_version", str),
    ("status_code", int), ("bytes_transferred", int),
)


def record(host, request, status, tail=b""):
    return host + b' - - [31/Aug/1995:13:19:14 -0400] "' + request + b'" ' + status + tail


@unittest.skipUnless(os.environ.get("RUN_PIG_TESTS") == "1", "set RUN_PIG_TESTS=1 for Docker/Pig")
class PigIntegration(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.folder = Path(self.tmp.name)

    def start_pig(self, size):
        runner = PipelineFactory.create("pig", None, size)
        self.addCleanup(runner.close)
        runner.prepare()
        return runner

    def test_multifile_queries_and_all_nine_fields(self):
        first = self.folder / "first.log"
        first.write_bytes(
            record(b"repeat", b"GET /caf\xe9\x85s HTTP/1.0", b"400") + b"\r\n\r\n"
            + record(b"repeat", b"GET /caf\xe9\x85s", b"599", b" -")
        )
        empty = self.folder / "empty.log"
        empty.touch()
        second = self.folder / "second.gz"
        with gzip.open(second, "wb") as out:
            out.write(record(b"repeat", b"GET /caf\xe9\x85s HTTP/1.0", b"600", b" 3000000000") + b"\n")
            out.write(record(b"other", b"GET /caf\xe9\x85s", b"404", b" junk\t") + b"\n")
            out.write(record(b"no-path", b"", b"500", b"  ") + b"\n")
            out.write(record(b"repeat", b'GET /caf\xe9\x85s HT"TP/1.0', b"399", b" 5") + b"\n")
            out.write(record(b"bare-cr", b"GET\r/cr HTTP/1.0", b"200", b" 1") + b"\n")
        files = [first, empty, second, FIXTURE]
        size = 5
        runner = self.start_pig(size)
        expected = compute(files, size)
        self.assertEqual(runner.load_input(files), expected["total_records"])
        self.assertEqual((runner.work / "batches" / "1-1.log").read_bytes(), first.read_bytes())
        batches = runner.parse_and_batch()
        self.assertEqual(batches, expected["batches"])
        self.assertEqual(batches[0], {"batch_id": 1, "record_count": 5, "malformed_count": 1})
        self.assertEqual(batches[-1]["record_count"], 4)

        results = [runner.run_query(name) for name in QUERY_NAMES]
        for index, rows in enumerate(results, 1):
            self.assertEqual(rows, expected[f"q{index}"])
        cafe = next(row for row in results[1] if row["resource_path"] == "/caf\xe9\x85s")
        self.assertEqual((cafe["request_count"], cafe["total_bytes"], cafe["distinct_host_count"]),
                         (5, 3000000005, 2))

        # Read the actual structured Pig intermediate for this fixture only.
        (runner.work / "probe.pig").write_text(
            "records = LOAD '/tmp/nasa-parsed' USING BinStorage();\n"
            "STORE records INTO '/run-data/probe' USING PigStorage();\n", encoding="utf-8",
        )
        runner._run("probe", script_path="/run-data/probe.pig")
        columns = tuple((key, convert if convert is int else lambda value: value or None)
                        for key, convert in STRUCTURED_COLUMNS)
        actual = Counter(tuple(row.values()) for row in runner._read("probe", columns))
        lines = (line for path in files for line in _lines(path))
        expected_rows = Counter()
        for index, line in enumerate(lines):
            if parsed := parse_line(line):
                expected_rows[(index // size + 1, *parsed.values())] += 1
        self.assertEqual(actual, expected_rows)

    def test_all_malformed_and_empty_input(self):
        source = self.folder / "junk.log"
        source.write_bytes(b"junk\n\n\xff")
        runner = self.start_pig(2)
        with self.assertRaisesRegex(ValueError, "no log records"):
            runner.load_input([])
        self.assertEqual(runner.load_input([source]), 3)
        self.assertEqual(runner.parse_and_batch(), [
            {"batch_id": 1, "record_count": 2, "malformed_count": 2},
            {"batch_id": 2, "record_count": 1, "malformed_count": 1},
        ])
        self.assertEqual([runner.run_query(name) for name in QUERY_NAMES], [[], [], []])
