"""Tests of the web API contract and of the input validation of the engine. No database or backend is needed.

Run:  python -m unittest discover -s tests -v
"""
import sys
import unittest
from pathlib import Path

ENGINE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ENGINE))
sys.path.insert(0, str(ENGINE.parent / "backend"))

from orchestrator.engine import execute_run  # noqa: E402

try:
    import app as web
    from fastapi import HTTPException
    from starlette.routing import Match
except ImportError:                                      # web dependencies not installed
    web = None


class EngineValidation(unittest.TestCase):
    """execute_run refuses bad input before anything is recorded."""

    def test_unknown_backend(self):
        with self.assertRaises(ValueError):
            execute_run("oracle-db", 10)

    def test_batch_size_must_be_positive(self):
        for bad in (0, -5):
            with self.subTest(batch_size=bad), self.assertRaises(ValueError):
                execute_run("mongodb", bad)

    def test_missing_input_file(self):
        with self.assertRaises(ValueError):
            execute_run("mongodb", 10, files=[ENGINE / "no_such_file.log"])


@unittest.skipIf(web is None, "FastAPI is not installed (pip install -r backend/requirements.txt)")
class ApiContract(unittest.TestCase):
    def endpoint_for(self, path, method="GET"):
        scope = {"type": "http", "path": path, "method": method, "root_path": "", "query_string": b"", "headers": []}
        for route in web.app.routes:
            match, child = route.matches(scope)
            if match == Match.FULL:
                return route.endpoint.__name__, child["path_params"]
        return None, None

    def test_csv_route_is_not_shadowed_by_the_json_route(self):
        self.assertEqual(self.endpoint_for("/api/runs/3/results/q1.csv"), ("run_results_csv", {"run_id": "3", "query": "q1"}))
        self.assertEqual(self.endpoint_for("/api/runs/3/results/q1")[0], "run_results")

    def test_every_endpoint_the_frontend_uses_exists(self):
        used = [("/api/backends", "GET"), ("/api/config", "GET"), ("/api/summary", "GET"), ("/api/runs", "GET"),
                ("/api/runs/1", "GET"), ("/api/runs/1/results/q2", "GET"), ("/api/runs/1/logs", "GET"),
                ("/api/runs/1/verify", "POST"), ("/api/runs/1/acceptance", "GET"), ("/api/compare", "GET"),
                ("/api/runs", "POST"), ("/api/live/cancel", "POST"), ("/api/live", "GET"), ("/api/live/stream", "GET")]
        for path, method in used:
            with self.subTest(path=path, method=method):
                self.assertIsNotNone(self.endpoint_for(path, method)[0])

    def test_start_run_rejects_unknown_backend_and_bad_batch_size(self):
        with self.assertRaises(HTTPException) as ctx:
            web.start_run(web.RunRequest(pipeline="nope", batch_size=10))
        self.assertEqual(ctx.exception.status_code, 400)
        with self.assertRaises(HTTPException) as ctx:
            web.start_run(web.RunRequest(pipeline="mongodb", batch_size=0))
        self.assertEqual(ctx.exception.status_code, 400)

    def test_start_run_rejects_missing_input_file(self):
        with self.assertRaises(HTTPException) as ctx:
            web.start_run(web.RunRequest(pipeline="mongodb", batch_size=10, files=["no_such_file.log"]))
        self.assertEqual(ctx.exception.status_code, 400)

    def test_unknown_query_name_is_a_404(self):
        with self.assertRaises(HTTPException) as ctx:
            web._query_name("q9")
        self.assertEqual(ctx.exception.status_code, 404)
        self.assertEqual(web._query_name("q2"), "q2_top_resources")

    def test_compare_needs_two_runs(self):
        with self.assertRaises(HTTPException) as ctx:
            web.compare("1")
        self.assertEqual(ctx.exception.status_code, 400)

    def test_all_four_backends_are_described(self):
        self.assertEqual(set(web.BACKEND_INFO), {"mongodb", "mapreduce", "pig", "hive"})


if __name__ == "__main__":
    unittest.main()
