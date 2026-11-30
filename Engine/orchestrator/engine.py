"""Common execution engine used by BOTH the CLI and the web UI.

This is the flow of the original main.py (setup -> timed load / parse / three queries / result load ->
finalize) turned into a function, so that one implementation serves every interface. Changes against
the original flow (all additive):
  * every printed line of the selected backend is captured into a RunLog (real logs, timestamps, levels)
  * stage events are reported through `on_event` (live dashboard)
  * a failed or cancelled run is recorded in MySQL together with its partial log
  * only one run can be active at a time (process lock + MySQL named lock, shared by CLI and web UI)
  * the dataset and configuration of each run and its log are stored in MySQL (run_config, run_logs)
The timing boundaries are the original ones: the timer starts when the input reading starts and stops
right after the result rows are committed to MySQL. Setup, server start-up and log saving are not timed.
"""
import contextlib
import platform
import threading
import traceback
from pathlib import Path

from orchestrator.config import load_config, official_files
from orchestrator.db_loader import ResultStore, now
from orchestrator.logbus import RunLog
from orchestrator.runner import PIPELINES, QUERY_NAMES, PipelineFactory
from orchestrator.timer import RunTimer

STAGE_NAMES = ["load", "parse"] + list(QUERY_NAMES) + ["result_load"]

_process_lock = threading.Lock()


class RunBusy(RuntimeError):
    """Another run is already active (in this process, or in another process such as the CLI)."""


class RunCancelled(RuntimeError):
    pass


def execute_run(pipeline, batch_size=50000, files=None, data_dir=None, log=None, cancel=None,
                on_event=None, cfg=None):
    """Run the complete ETL + the three queries on exactly ONE backend and store everything in MySQL.

    Returns a summary dict: run_id, status ('success' | 'failed' | 'cancelled'), pipeline, runtime,
    totals, stage timings and (on failure) the error text. Raises ValueError for invalid input and
    RunBusy when another run is active; nothing is recorded in those two cases.
    """
    if pipeline not in PIPELINES:
        raise ValueError("unknown pipeline '%s' (choose one of %s)" % (pipeline, ", ".join(PIPELINES)))
    if int(batch_size) < 1:
        raise ValueError("batch size must be >= 1")
    batch_size = int(batch_size)
    cfg = cfg or load_config()
    files = [Path(f) for f in files] if files else official_files(data_dir)
    for f in files:
        if not Path(f).exists():
            raise ValueError("input file not found: %s" % f)
    log = log or RunLog()
    cancel = cancel or threading.Event()
    emit = on_event or (lambda event: None)

    def check_cancel():
        if cancel.is_set():
            raise RunCancelled("run cancelled by the user")

    store = ResultStore(cfg)
    if not _process_lock.acquire(blocking=False):
        raise RunBusy("another run is already active")
    lock_con = None
    runner = None
    try:
        store.ensure_schema()
        lock_con = store.acquire_run_lock()
        if lock_con is None:
            raise RunBusy("another run is already active (CLI or web UI)")

        writer = log.writer()
        with contextlib.redirect_stdout(writer):
            result = _run_locked(pipeline, batch_size, files, cfg, store, log, check_cancel, emit, writer, cancel)
        writer.close_and_flush()
        return result
    finally:
        if lock_con is not None:
            store.release_run_lock(lock_con)
        _process_lock.release()


def _start_cancel_watcher(runner, cancel, log):
    """Stops the work that is running right now when the cancel flag is set.

    The stage runs in the calling thread and blocks (an aggregation, a Hadoop job, a Pig script), so it cannot
    notice the flag itself. This watcher thread calls runner.cancel() - repeatedly, because a kill can land
    between two operations - until the run has finished. Returns a function that stops the watcher."""
    finished = threading.Event()

    def watch():
        announced = False
        while not finished.is_set():
            if cancel.wait(0.2):
                if not announced:
                    log.warning("Cancellation requested - stopping the running %s job ..." % runner.name)
                    announced = True
                try:
                    runner.cancel()
                except Exception as exc:        # best effort: the stage boundary check still applies
                    log.warning("cancel request reported: %s" % exc)
                finished.wait(1.0)

    thread = threading.Thread(target=watch, name="cancel-watcher", daemon=True)
    thread.start()
    return finished.set


def _run_locked(pipeline, batch_size, files, cfg, store, log, check_cancel, emit, writer, cancel):
    log.info("Pipeline: %s | Batch size: %d | Files: %s" % (pipeline, batch_size, ", ".join(f.name for f in files)))
    emit({"type": "start", "pipeline": pipeline, "batch_size": batch_size, "files": [f.name for f in files]})
    runner = None
    timer = RunTimer()
    started_at = now()
    try:
        runner = PipelineFactory.create(pipeline, cfg, batch_size)
        log.info("Preparing the %s backend (not timed) ..." % pipeline)
        runner.prepare()            # not timed (connect, reset working state, start containers)
    except Exception as exc:
        return _fail(store, log, emit, pipeline, batch_size, files, started_at, 0.0, exc, runner,
                     "setup failed - is the %s backend running and are the settings correct?" % pipeline)

    config = {"backend": pipeline, "batch_size": batch_size, "host": platform.node(),
              "python": platform.python_version()}
    stop_watcher = _start_cancel_watcher(runner, cancel, log)
    try:
        timer.start()               # runtime starts when input reading starts
        check_cancel()

        def stage(name, fn):
            check_cancel()
            emit({"type": "stage", "name": name, "state": "start"})
            log.info("Stage %s started" % name)
            with timer.stage(name) as s:
                out = fn(s)
            seconds, rows = timer.stages[-1][1], timer.stages[-1][2]
            writer.close_and_flush()
            log.info("Stage %s finished in %.2f s (%d rows)" % (name, seconds, rows))
            emit({"type": "stage", "name": name, "state": "end", "seconds": seconds, "rows": rows})
            return out

        def do_load(s):
            s["rows"] = runner.load_input(files)

        stage("load", do_load)

        def do_parse(s):
            out = runner.parse_and_batch()
            s["rows"] = len(out)
            return out

        batches = stage("parse", do_parse)
        total_records = sum(b["record_count"] for b in batches)
        malformed = sum(b["malformed_count"] for b in batches)
        non_empty = [b for b in batches if b["record_count"] > 0]
        if not non_empty:
            raise ValueError("the input files contain no log lines")
        # Real per-batch statistics returned by the backend (first and last three; all of them are stored in MySQL).
        shown = batches if len(batches) <= 6 else batches[:3] + batches[-3:]
        for b in shown:
            log.info("Batch %d: %d records, %d malformed" % (b["batch_id"], b["record_count"], b["malformed_count"]))
        if len(batches) > len(shown):
            log.info("... %d batches in total (batch size %d), per-batch statistics are stored in MySQL"
                     % (len(batches), batch_size))
        meta = {
            "pipeline_name": pipeline, "batch_size": batch_size,
            "total_records": total_records, "malformed_records": malformed,
            "total_batches": len(non_empty),
            "avg_batch_size": total_records / len(non_empty), "started_at": started_at,
        }
        emit({"type": "metrics", "total_records": total_records, "malformed_records": malformed,
              "total_batches": len(non_empty), "avg_batch_size": meta["avg_batch_size"]})

        results = {}
        for name in QUERY_NAMES:
            def do_query(s, name=name):
                results[name] = runner.run_query(name)
                s["rows"] = len(results[name])
            stage(name, do_query)
            emit({"type": "query", "name": name, "rows": len(results[name])})

        holder = {}

        def do_load_results(s):
            log.info("Loading results to MySQL ...")
            holder["run_id"] = store.write_results(meta, batches, results["q1_daily_traffic"],
                                                   results["q2_top_resources"], results["q3_hourly_errors"])
            s["rows"] = sum(len(v) for v in results.values())

        stage("result_load", do_load_results)
        run_id = holder["run_id"]
        runtime = timer.stop()      # runtime ends after the results are committed
        store.finalize_run(run_id, now(), runtime, timer.stages)
    except Exception as exc:
        stop_watcher()
        elapsed = timer.stop() if timer.total is None and timer._t0 is not None else (timer.total or 0.0)
        # A stage that was killed by cancel() fails with a backend-specific error: it is a cancelled run.
        status = "cancelled" if cancel.is_set() or isinstance(exc, RunCancelled) else "failed"
        return _fail(store, log, emit, pipeline, batch_size, files, started_at, elapsed, exc, runner,
                     "run %s" % status, status=status)
    stop_watcher()

    # not timed: close the backend, store dataset/config and the log under the run
    try:
        runner.close()
    except Exception as exc:        # a cleanup problem must not hide a successful run
        log.warning("backend cleanup reported: %s" % exc)
    summary = {
        "run_id": run_id, "status": "success", "pipeline": pipeline, "batch_size": batch_size,
        "runtime_seconds": runtime, "total_records": total_records, "malformed_records": malformed,
        "total_batches": len(non_empty), "avg_batch_size": meta["avg_batch_size"],
        "stages": [{"name": n, "seconds": s, "rows": r} for n, s, r in timer.stages],
    }
    log.success("Done. run_id=%d, runtime=%.1fs, records=%d, malformed=%d, batches=%d, avg batch size=%.1f"
                % (run_id, runtime, total_records, malformed, len(non_empty), meta["avg_batch_size"]))
    writer.close_and_flush()
    store.save_config(run_id, [str(f) for f in files], config)
    store.save_logs(run_id, log.entries)
    emit({"type": "done", **summary})
    return summary


def _fail(store, log, emit, pipeline, batch_size, files, started_at, elapsed, exc, runner, headline,
          status="failed"):
    """Record a failed / cancelled run together with its partial log and return its summary."""
    detail = str(exc) or exc.__class__.__name__
    if status == "cancelled":
        detail = "run cancelled by the user"
        log.warning("Run cancelled by the user; stored with its partial log")
    else:
        log.error("%s: %s" % (headline, detail))
        for line in traceback.format_exc().splitlines()[-6:]:
            log.error("  " + line)
    if runner is not None:
        try:
            runner.close()
        except Exception as close_exc:
            log.warning("backend cleanup reported: %s" % close_exc)
    run_id = None
    try:
        run_id = store.record_failure(pipeline, batch_size, started_at, elapsed, status=status)
        store.save_config(run_id, [str(f) for f in files],
                          {"backend": pipeline, "batch_size": batch_size, "host": platform.node()})
        store.save_logs(run_id, log.entries)
    except Exception as db_exc:
        log.error("could not record the %s run in MySQL: %s" % (status, db_exc))
    summary = {"run_id": run_id, "status": status, "pipeline": pipeline, "batch_size": batch_size,
               "runtime_seconds": elapsed, "error": detail}
    emit({"type": "done", **summary})
    return summary
