#!/usr/bin/env python3
"""Multi-pipeline ETL tool: run the same ETL + 3 queries on ONE chosen backend.

    python main.py --pipeline mongodb --batch-size 50000
    python main.py                       (interactive pipeline menu)
"""
import argparse
import sys
from pathlib import Path

from orchestrator.config import load_config, official_files
from orchestrator.db_loader import ResultStore, now
from orchestrator.runner import IMPLEMENTED_PIPELINES, PIPELINES, QUERY_NAMES, PipelineFactory
from orchestrator.timer import RunTimer


def choose_pipeline():
    print("Select exactly one execution pipeline:")
    for i, name in enumerate(PIPELINES, start=1):
        note = "" if name in IMPLEMENTED_PIPELINES else "  (Phase 2)"
        print("  %d) %s%s" % (i, name, note))
    while True:
        answer = input("Enter 1-%d: " % len(PIPELINES)).strip()
        if answer.isdigit() and 1 <= int(answer) <= len(PIPELINES):
            return PIPELINES[int(answer) - 1]


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--pipeline", choices=PIPELINES, help="execution backend (exactly one per run)")
    ap.add_argument("--batch-size", type=int, default=50000, help="records per batch (default 50000)")
    ap.add_argument("--files", nargs="+", metavar="FILE",
                    help="input files in logical order (default: official Jul95 then Aug95)")
    ap.add_argument("--data-dir", help="folder holding the official .gz files (default: project folder)")
    args = ap.parse_args(argv)

    if args.batch_size < 1:
        ap.error("--batch-size must be >= 1")
    pipeline = args.pipeline or choose_pipeline()
    cfg = load_config()
    files = [Path(f) for f in args.files] if args.files else official_files(args.data_dir)
    for f in files:
        if not f.exists():
            sys.exit("[ERROR] input file not found: %s" % f)

    print("[INFO] Pipeline: %s | Batch size: %d" % (pipeline, args.batch_size))
    try:
        runner = PipelineFactory.create(pipeline, cfg, args.batch_size)
    except NotImplementedError as exc:
        sys.exit("[ERROR] %s" % exc)

    store = ResultStore(cfg)
    try:
        store.ensure_schema()      # not timed
        runner.prepare()           # not timed (connect, reset working collections)
    except Exception as exc:
        runner.close()
        sys.exit("[ERROR] setup failed - are the selected backend and MySQL running, and are the settings in .env correct?\n"
                 "        %s" % exc)

    timer = RunTimer()
    started_at = now()
    timer.start()                  # runtime starts when input reading starts
    try:
        with timer.stage("load") as s:
            s["rows"] = runner.load_input(files)
        with timer.stage("parse") as s:
            batches = runner.parse_and_batch()
            s["rows"] = len(batches)
        results = {}
        for name in QUERY_NAMES:
            print("[INFO] Running %s ..." % name, flush=True)
            with timer.stage(name) as s:
                results[name] = runner.run_query(name)
                s["rows"] = len(results[name])

        total_records = sum(b["record_count"] for b in batches)
        malformed = sum(b["malformed_count"] for b in batches)
        non_empty = [b for b in batches if b["record_count"] > 0]
        meta = {
            "pipeline_name": pipeline, "batch_size": args.batch_size,
            "total_records": total_records, "malformed_records": malformed,
            "total_batches": len(non_empty),
            "avg_batch_size": total_records / len(non_empty), "started_at": started_at,
        }
        print("[INFO] Loading results to MySQL...", flush=True)
        with timer.stage("result_load") as s:
            run_id = store.write_results(meta, batches, results["q1_daily_traffic"],
                                         results["q2_top_resources"], results["q3_hourly_errors"])
            s["rows"] = sum(len(v) for v in results.values())
        runtime = timer.stop()     # runtime ends after the results are committed
        store.finalize_run(run_id, now(), runtime, timer.stages)
    except Exception as exc:
        elapsed = timer.stop() if timer.total is None else timer.total
        try:
            store.record_failure(pipeline, args.batch_size, started_at, elapsed)
        except Exception:
            pass
        sys.exit("[ERROR] run failed: %s" % exc)
    finally:
        runner.close()

    print("[INFO] Done. run_id=%d, runtime=%.1fs, records=%d, malformed=%d, batches=%d, avg batch size=%.1f"
          % (run_id, runtime, total_records, malformed, len(non_empty), meta["avg_batch_size"]))
    print("[INFO] Show the report with:  python reporting/cli_report.py --run-id %d" % run_id)


if __name__ == "__main__":
    main()
