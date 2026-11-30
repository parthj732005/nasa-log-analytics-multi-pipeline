#!/usr/bin/env python3
"""Batch-size experiment through the normal entry point (main.py), results read back from MySQL.

    python scripts/run_experiments.py --project-dir ../../Project --pipeline mapreduce \
        --sizes 10000 50000 100000 3461613 --repeats 3 --verify

For every batch size B and repetition it runs `main.py --pipeline P --batch-size B`, then reads
the run's metadata and stage timings from MySQL (pipeline_runs, stage_metrics), optionally checks
one run per B against the reference oracle (scripts/compare_results.py), and writes
  results/experiment-<pipeline>.csv   one row per run
  results/experiment-<pipeline>.md    median / min / max per batch size + stage medians
Nothing is estimated: every number comes from a stored run. Works for any backend.
"""
import argparse
import csv
import re
import statistics
import subprocess
import sys
import time
from pathlib import Path

STAGES = ("load", "parse", "q1_daily_traffic", "q2_top_resources", "q3_hourly_errors", "result_load")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--project-dir", type=Path, required=True)
    ap.add_argument("--pipeline", default="mapreduce")
    ap.add_argument("--sizes", type=int, nargs="+", default=[10000, 50000, 100000, 3461613])
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--verify", action="store_true", help="compare the first run of every B with the reference")
    ap.add_argument("--out-dir", type=Path, default=Path(__file__).resolve().parent.parent / "results")
    ap.add_argument("--run-ids", type=int, nargs="*", help="only summarise these existing runs (no new runs)")
    args = ap.parse_args(argv)
    project = args.project_dir.resolve()
    sys.path.insert(0, str(project))
    from orchestrator.config import load_config
    from orchestrator.db_loader import ResultStore

    run_ids, verified = list(args.run_ids or []), {}
    if not args.run_ids:
        for size in args.sizes:
            for rep in range(1, args.repeats + 1):
                print("\n##### %s  B=%d  repetition %d/%d" % (args.pipeline, size, rep, args.repeats), flush=True)
                proc = subprocess.run([sys.executable, "main.py", "--pipeline", args.pipeline,
                                       "--batch-size", str(size)], cwd=project, text=True,
                                      stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                print(proc.stdout[-1500:], flush=True)
                m = re.search(r"run_id=(\d+)", proc.stdout)
                if proc.returncode != 0 or not m:
                    sys.exit("run failed - stopping the experiment")
                run_id = int(m.group(1))
                run_ids.append(run_id)
                if args.verify and rep == 1:
                    check = subprocess.run([sys.executable, "scripts/compare_results.py", "--run-id", str(run_id)],
                                           cwd=project, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                    print(check.stdout, flush=True)
                    verified[run_id] = "PASS" if check.returncode == 0 else "FAIL"
                time.sleep(2)

    con = ResultStore(load_config()).connect()
    rows = []
    with con.cursor() as cur:
        for run_id in run_ids:
            cur.execute("SELECT run_id, pipeline_name, batch_size, total_records, malformed_records, total_batches,"
                        " avg_batch_size, runtime_seconds, status, started_at FROM pipeline_runs WHERE run_id=%s",
                        (run_id,))
            cols = [d[0] for d in cur.description]
            run = dict(zip(cols, cur.fetchone()))
            cur.execute("SELECT stage_name, runtime_seconds FROM stage_metrics WHERE run_id=%s", (run_id,))
            run.update({name: sec for name, sec in cur.fetchall()})
            run["reference_check"] = verified.get(run_id, "")
            rows.append(run)
    con.close()

    args.out_dir.mkdir(parents=True, exist_ok=True)
    fields = ["run_id", "pipeline_name", "batch_size", "total_records", "malformed_records", "total_batches",
              "avg_batch_size", "runtime_seconds", *STAGES, "status", "reference_check", "started_at"]
    csv_path = args.out_dir / ("experiment-%s.csv" % args.pipeline)
    with csv_path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)

    lines = ["# Batch-size experiment - %s" % args.pipeline, "",
             "Runs: %s. Runtime = first input read to MySQL commit (seconds)." % ", ".join(map(str, run_ids)), "",
             "| B | runs | batches | avg batch size | median runtime | min | max |" + "".join(
                 " %s |" % s for s in STAGES),
             "|---:|---:|---:|---:|---:|---:|---:|" + "---:|" * len(STAGES)]
    for size in sorted({r["batch_size"] for r in rows}):
        group = [r for r in rows if r["batch_size"] == size and r["status"] == "success"]
        rt = [r["runtime_seconds"] for r in group]
        stage_medians = "".join(" %.1f |" % statistics.median(r.get(s, 0.0) for r in group) for s in STAGES)
        lines.append("| %d | %d | %d | %.1f | %.1f | %.1f | %.1f |%s" % (
            size, len(group), group[0]["total_batches"], group[0]["avg_batch_size"],
            statistics.median(rt), min(rt), max(rt), stage_medians))
    lines += ["", "| run | B | runtime (s) | records | malformed | batches | reference check |",
              "|---:|---:|---:|---:|---:|---:|---|"]
    lines += ["| %d | %d | %.1f | %d | %d | %d | %s |" % (
        r["run_id"], r["batch_size"], r["runtime_seconds"], r["total_records"], r["malformed_records"],
        r["total_batches"], r["reference_check"] or "-") for r in rows]
    md_path = args.out_dir / ("experiment-%s.md" % args.pipeline)
    md_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\nWrote %s and %s" % (csv_path, md_path))


if __name__ == "__main__":
    main()
