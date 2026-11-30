"""Contract tests: every backend implements the same interface, the same three queries and the same schema.

No database or backend service is needed (static checks of the source files), so these run anywhere, also in CI.

Run:  python -m unittest discover -s tests -v
"""
import re
import sys
import unittest
from pathlib import Path

ENGINE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ENGINE))

from orchestrator.runner import PIPELINES, QUERY_NAMES, PipelineFactory, PipelineRunner  # noqa: E402
from orchestrator.spec import LOG_RE, REQUEST_RE  # noqa: E402

BACKENDS = ENGINE / "backends"
HIVE_SQL = BACKENDS / "hive" / "nasa_hive" / "sql"
PIG_SCRIPTS = BACKENDS / "pig" / "nasa_pig" / "scripts"
MR_JAVA = BACKENDS / "mapreduce" / "nasa_mapreduce" / "java" / "nasa" / "mr"


def text(path):
    return Path(path).read_text(encoding="utf-8")


class Backends(unittest.TestCase):
    def test_exactly_four_pipelines_and_three_queries(self):
        self.assertEqual(set(PIPELINES), {"mongodb", "mapreduce", "pig", "hive"})
        self.assertEqual(QUERY_NAMES, ("q1_daily_traffic", "q2_top_resources", "q3_hourly_errors"))

    def test_every_backend_runner_implements_the_common_interface(self):
        import nasa_hive.runner as hive
        import nasa_mapreduce.runner as mapreduce
        import nasa_pig.runner as pig
        from pipelines.mongodb.runner import MongoRunner
        runners = {"mongodb": MongoRunner, "mapreduce": mapreduce.MapReduceRunner,
                   "pig": pig.PigRunner, "hive": hive.HiveRunner}
        self.assertEqual(set(runners), set(PIPELINES))
        for name, cls in runners.items():
            with self.subTest(backend=name):
                self.assertTrue(issubclass(cls, PipelineRunner))
                self.assertEqual(cls.name, name)
                for method in ("prepare", "load_input", "parse_and_batch", "run_query", "cancel", "close"):
                    self.assertTrue(callable(getattr(cls, method, None)), method)

    def test_factory_rejects_unknown_backend(self):
        with self.assertRaises(Exception):
            PipelineFactory.create("not-a-backend", None, 10)


class SharedParsingSpecification(unittest.TestCase):
    def test_log_regex_compiles_and_has_eleven_groups(self):
        self.assertEqual(re.compile(LOG_RE).groups, 11)
        re.compile(REQUEST_RE)

    def test_missing_bytes_field_is_still_a_valid_line(self):
        m = re.compile(LOG_RE).match('h - - [01/Jul/1995:00:00:01 -0400] "GET / HTTP/1.0" 200')
        self.assertIsNotNone(m)
        self.assertIsNone(m.group(11))

    def test_all_backends_take_the_regex_from_the_shared_specification(self):
        self.assertIn("{log_pattern}", text(HIVE_SQL / "parse.sql"))
        self.assertIn('spec.get("LOG_RE")', text(MR_JAVA / "Driver.java"))
        self.assertIn("patterns.txt", text(ENGINE / "pipelines" / "mongodb" / "runner.py")
                      + text(ENGINE / "orchestrator" / "spec.py"))


class QueryDefinitionsAreEquivalent(unittest.TestCase):
    """The same Q1-Q3 logic is present in the native code of each backend."""

    def test_query_files_exist_for_every_backend(self):
        for q in QUERY_NAMES:
            self.assertTrue((HIVE_SQL / ("%s.sql" % q)).exists(), q)
        for i in (1, 2, 3):
            self.assertTrue((PIG_SCRIPTS / ("q%d.pig" % i)).exists(), i)
        self.assertTrue((MR_JAVA / "Queries.java").exists())

    def test_q2_is_top_20_by_count_then_path_in_every_backend(self):
        self.assertIn("LIMIT 20", text(HIVE_SQL / "q2_top_resources.sql"))
        self.assertIn("request_count DESC, resource_path ASC", text(HIVE_SQL / "q2_top_resources.sql"))
        self.assertIn("LIMIT ranked 20", text(PIG_SCRIPTS / "q2.pig"))
        self.assertIn("request_count DESC, resource_path ASC", text(PIG_SCRIPTS / "q2.pig"))
        mongo = text(ENGINE / "pipelines" / "mongodb" / "runner.py")
        self.assertIn('{"$limit": 20}', mongo)
        self.assertIn('{"request_count": -1, "_id": 1}', mongo)

    def test_q2_ignores_missing_paths(self):
        self.assertIn("resource_path IS NOT NULL", text(HIVE_SQL / "q2_top_resources.sql"))
        self.assertIn("resource_path IS NOT NULL", text(PIG_SCRIPTS / "q2.pig"))
        self.assertIn('"path": {"$ne": None}', text(ENGINE / "pipelines" / "mongodb" / "runner.py"))

    def test_q3_counts_status_400_to_599_as_errors_in_every_backend(self):
        self.assertRegex(text(HIVE_SQL / "q3_hourly_errors.sql"), r"BETWEEN 400 AND 599")
        self.assertRegex(text(PIG_SCRIPTS / "q3.pig"), r">= 400 AND status_code <= 599")
        mongo = text(ENGINE / "pipelines" / "mongodb" / "runner.py")
        self.assertIn('["$status_code", 400]', mongo)
        self.assertIn('["$status_code", 599]', mongo)
        java = text(MR_JAVA / "Queries.java")
        self.assertIn("400", java)
        self.assertIn("599", java)

    def test_queries_group_by_the_required_keys(self):
        self.assertIn("GROUP BY log_date, status_code", text(HIVE_SQL / "q1_daily_traffic.sql"))
        self.assertIn("GROUP BY log_date, log_hour", text(HIVE_SQL / "q3_hourly_errors.sql"))


class ReportingSchema(unittest.TestCase):
    SQL = text(ENGINE / "schema" / "create_schema.sql")

    def table(self, name):
        m = re.search(r"CREATE TABLE IF NOT EXISTS %s \((.*?)\n\);" % name, self.SQL, re.S)
        self.assertIsNotNone(m, name)
        return m.group(1)

    def test_all_tables_exist(self):
        for name in ("pipeline_runs", "run_batches", "stage_metrics", "q1_daily_traffic", "q2_top_resources",
                     "q3_hourly_errors", "run_config", "run_logs"):
            self.table(name)

    def test_result_tables_carry_pipeline_run_batch_and_execution_time(self):
        for name in ("q1_daily_traffic", "q2_top_resources", "q3_hourly_errors"):
            body = self.table(name)
            for column in ("run_id", "pipeline_name", "batch_id", "executed_at"):
                self.assertIn(column, body, "%s.%s" % (name, column))

    def test_run_table_has_runtime_and_batch_statistics(self):
        body = self.table("pipeline_runs")
        for column in ("pipeline_name", "batch_size", "total_records", "malformed_records", "total_batches",
                       "avg_batch_size", "started_at", "finished_at", "runtime_seconds", "status"):
            self.assertIn(column, body, column)

    def test_query_output_columns_match_the_assignment(self):
        expected = {
            "q1_daily_traffic": ("log_date", "status_code", "request_count", "total_bytes"),
            "q2_top_resources": ("resource_path", "request_count", "total_bytes", "distinct_host_count"),
            "q3_hourly_errors": ("log_date", "log_hour", "error_request_count", "total_request_count",
                                 "error_rate", "distinct_error_hosts"),
        }
        for name, columns in expected.items():
            for column in columns:
                self.assertIn(column, self.table(name), "%s.%s" % (name, column))


if __name__ == "__main__":
    unittest.main()
