"""Tests of the batching and query semantics, computed by the independent reference oracle on the 106-line
edge-case fixture (10 malformed lines). They need no database and no backend.

Run:  python -m unittest discover -s tests -v
"""
import sys
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE))

from reference_oracle import compute  # noqa: E402

FIXTURE = HERE / "fixtures" / "edge_cases.log"


class FixtureTotals(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.ref = compute([FIXTURE], 10)

    def test_totals_count_every_line_including_malformed(self):
        self.assertEqual(self.ref["total_records"], 106)
        self.assertEqual(self.ref["malformed_records"], 10)

    def test_batches_start_at_one_are_sequential_and_keep_the_partial_last_batch(self):
        ids = [b["batch_id"] for b in self.ref["batches"]]
        self.assertEqual(ids, list(range(1, 12)))
        counts = [b["record_count"] for b in self.ref["batches"]]
        self.assertEqual(counts, [10] * 10 + [6])
        self.assertEqual(sum(counts), 106)
        self.assertEqual(sum(b["malformed_count"] for b in self.ref["batches"]), 10)

    def test_average_batch_size_is_total_records_over_non_empty_batches(self):
        non_empty = [b for b in self.ref["batches"] if b["record_count"] > 0]
        self.assertAlmostEqual(self.ref["total_records"] / len(non_empty), 106 / 11)

    def test_result_sizes(self):
        self.assertEqual((len(self.ref["q1"]), len(self.ref["q2"]), len(self.ref["q3"])), (21, 20, 15))


class QuerySemantics(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.ref = compute([FIXTURE], 10)
        cls.valid = cls.ref["total_records"] - cls.ref["malformed_records"]

    def test_q1_covers_every_valid_request_once(self):
        self.assertEqual(sum(r["request_count"] for r in self.ref["q1"]), self.valid)
        keys = [(r["log_date"], r["status_code"]) for r in self.ref["q1"]]
        self.assertEqual(keys, sorted(set(keys)))

    def test_q2_is_at_most_20_ordered_by_count_desc_then_path(self):
        rows = self.ref["q2"]
        self.assertLessEqual(len(rows), 20)
        order = [(-r["request_count"], r["resource_path"]) for r in rows]
        self.assertEqual(order, sorted(order))
        for r in rows:
            self.assertIsNotNone(r["resource_path"])
            self.assertLessEqual(r["distinct_host_count"], r["request_count"])

    def test_q3_error_rate_is_errors_over_total(self):
        self.assertEqual(sum(r["total_request_count"] for r in self.ref["q3"]), self.valid)
        for r in self.ref["q3"]:
            self.assertLessEqual(r["error_request_count"], r["total_request_count"])
            self.assertLessEqual(r["distinct_error_hosts"], r["error_request_count"])
            self.assertAlmostEqual(r["error_rate"], r["error_request_count"] / r["total_request_count"], places=12)

    def test_queries_are_global_so_the_batch_size_does_not_change_them(self):
        other = compute([FIXTURE], 50)
        for key in ("q1", "q2", "q3"):
            self.assertEqual(other[key], self.ref[key], key)
        self.assertEqual(other["total_records"], 106)
        self.assertEqual(len(other["batches"]), 3)          # ceil(106 / 50)


class FileOrder(unittest.TestCase):
    def test_batch_numbers_follow_the_order_of_the_input_files(self):
        once = compute([FIXTURE], 10)
        twice = compute([FIXTURE, FIXTURE], 10)
        self.assertEqual(twice["total_records"], 212)
        self.assertEqual(len(twice["batches"]), 22)          # ceil(212 / 10)
        self.assertEqual(twice["malformed_records"], 2 * once["malformed_records"])


if __name__ == "__main__":
    unittest.main()
