"""Tests for the common execution engine (log capture, failure recording, history, single-run lock).

The pure tests always run. The integration tests need the real MongoDB and MySQL and are skipped when
those are not reachable.
"""
import sys
import threading
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from orchestrator import availability, history  # noqa: E402
from orchestrator.engine import RunBusy, execute_run  # noqa: E402
from orchestrator.logbus import RunLog  # noqa: E402

FIXTURE = ROOT / "tests" / "fixtures" / "edge_cases.log"


class LogCapture(unittest.TestCase):
    def test_printed_lines_become_leveled_entries(self):
        log = RunLog()
        writer = log.writer()
        writer.write("[INFO] hello\n[ERROR] bad thing\n  [pig] 2026 WARN something\nplain line\npartial")
        writer.close_and_flush()
        levels = [(e["level"], e["message"]) for e in log.entries]
        self.assertEqual(levels, [("INFO", "hello"), ("ERROR", "bad thing"),
                                  ("WARNING", "[pig] 2026 WARN something"), ("INFO", "plain line"),
                                  ("INFO", "partial")])

    def test_listener_receives_every_entry(self):
        seen = []
        log = RunLog(listener=seen.append)
        log.info("a")
        log.success("b")
        self.assertEqual([e["level"] for e in seen], ["INFO", "SUCCESS"])


def _services_up():
    cfg_ok = availability.check_mysql()["available"]
    mongo_ok = availability.check_mongodb(availability.load_config())["available"]
    return cfg_ok and mongo_ok


def _purge_runs_after(baseline):
    """Delete the runs a test created (children first), so the tests leave the user's history untouched."""
    from orchestrator.db_loader import ResultStore
    con = ResultStore(availability.load_config()).connect()
    try:
        with con.cursor() as cur:
            for table in ("run_logs", "run_config", "q1_daily_traffic", "q2_top_resources",
                          "q3_hourly_errors", "stage_metrics", "run_batches"):
                cur.execute("DELETE FROM %s WHERE run_id > %%s" % table, (baseline,))
            cur.execute("DELETE FROM pipeline_runs WHERE run_id > %s", (baseline,))
        con.commit()
    finally:
        con.close()


@unittest.skipUnless(_services_up(), "MongoDB and MySQL are not running")
class EngineIntegration(unittest.TestCase):
    baseline = 0

    @classmethod
    def setUpClass(cls):
        runs = history.list_runs(limit=1)
        cls.baseline = runs[0]["run_id"] if runs else 0

    @classmethod
    def tearDownClass(cls):
        _purge_runs_after(cls.baseline)

    def test_successful_run_is_stored_with_logs_results_and_config(self):
        events = []
        result = execute_run("mongodb", 10, [FIXTURE], on_event=events.append)
        self.assertEqual(result["status"], "success")
        self.assertEqual((result["total_records"], result["malformed_records"], result["total_batches"]),
                         (106, 10, 11))
        run = history.get_run(result["run_id"])
        self.assertEqual([s["stage_name"] for s in run["stages"]],
                         ["load", "parse", "q1_daily_traffic", "q2_top_resources", "q3_hourly_errors", "result_load"])
        self.assertEqual(len(history.get_query(result["run_id"], "q2_top_resources")), 20)
        logs = history.get_logs(result["run_id"])
        self.assertTrue(any(entry["level"] == "SUCCESS" for entry in logs))
        self.assertIsNotNone(run["config"])
        self.assertEqual(events[-1]["type"], "done")
        self.assertTrue(history.verify_against_oracle(result["run_id"], [FIXTURE])["passed"])

    def test_failed_run_is_recorded_with_its_partial_log(self):
        # HiveServer2 is not running in the test environment, or it fails during setup: either way the run
        # must be recorded as failed (never silently switched to another backend).
        cfg = availability.load_config()
        cfg.hive_port = 1          # nothing listens here
        result = execute_run("hive", 10, [FIXTURE], cfg=cfg)
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["pipeline"], "hive")
        run = history.get_run(result["run_id"])
        self.assertEqual(run["status"], "failed")
        self.assertEqual(history.get_query(result["run_id"], "q1_daily_traffic"), [])
        self.assertTrue(any(e["level"] == "ERROR" for e in history.get_logs(result["run_id"])))

    def test_second_run_is_refused_while_one_is_active(self):
        started, release = threading.Event(), threading.Event()

        def on_event(event):
            if event.get("type") == "stage" and event.get("state") == "start":
                started.set()
                release.wait(10)

        holder = {}
        worker = threading.Thread(
            target=lambda: holder.update(execute_run("mongodb", 10, [FIXTURE], on_event=on_event)))
        worker.start()
        try:
            self.assertTrue(started.wait(20))
            with self.assertRaises(RunBusy):
                execute_run("mongodb", 10, [FIXTURE])
        finally:
            release.set()
            worker.join(60)
        self.assertEqual(holder.get("status"), "success")

    def test_cancel_stops_a_blocking_stage_through_the_backend(self):
        """A stage that blocks (like an aggregation or a Hadoop job) is stopped by runner.cancel(), called from the
        engine's watcher thread, and the run is recorded as cancelled within a second or two."""
        import time
        from unittest import mock
        from orchestrator.runner import PipelineRunner

        class Blocking(PipelineRunner):
            name = "stub"
            cancel_calls = 0

            def prepare(self):
                pass

            def load_input(self, files):
                for _ in range(300):                   # would block for 30 s
                    if self.cancel_requested:
                        raise RuntimeError("job killed")
                    time.sleep(0.1)
                return 1

            def parse_and_batch(self):
                return []

            def run_query(self, name):
                return []

            def cancel(self):
                Blocking.cancel_calls += 1
                super().cancel()

        cancel = threading.Event()
        threading.Timer(0.6, cancel.set).start()
        started = time.time()
        with mock.patch("orchestrator.engine.PipelineFactory.create", return_value=Blocking(None, 10)):
            result = execute_run("mongodb", 10, [FIXTURE], cancel=cancel)
        self.assertEqual(result["status"], "cancelled")
        self.assertLess(time.time() - started, 8)
        self.assertGreaterEqual(Blocking.cancel_calls, 1)
        self.assertEqual(history.get_run(result["run_id"])["status"], "cancelled")

    def test_cancel_before_start_records_cancelled_run(self):
        cancel = threading.Event()
        cancel.set()
        result = execute_run("mongodb", 10, [FIXTURE], cancel=cancel)
        self.assertEqual(result["status"], "cancelled")

    def test_history_lists_runs_and_compare_finds_them_equivalent(self):
        first = execute_run("mongodb", 10, [FIXTURE])
        second = execute_run("mongodb", 10, [FIXTURE])
        listed = [r["run_id"] for r in history.list_runs(limit=50)]
        self.assertIn(first["run_id"], listed)
        self.assertIn(second["run_id"], listed)
        comparison = history.compare([first["run_id"], second["run_id"]])
        self.assertTrue(comparison["same_dataset_and_batch_size"])
        self.assertTrue(all(comparison["runs"][1]["equivalent_to_first"].values()))


if __name__ == "__main__":
    unittest.main()
