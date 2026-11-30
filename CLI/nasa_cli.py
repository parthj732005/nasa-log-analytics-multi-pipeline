#!/usr/bin/env python3
"""NASA Web Server Log Analytics - unified CLI.

Interactive menu (no arguments) or one-shot sub-commands. It uses exactly the same engine, MySQL layer
and history functions as the web UI (../Engine), so a run started here shows up in the web UI and vice versa.

    python nasa_cli.py                                   interactive menu
    python nasa_cli.py check                             backend availability
    python nasa_cli.py run --pipeline mongodb --batch-size 50000
    python nasa_cli.py runs                              run history (every run is stored in MySQL)
    python nasa_cli.py show 12 [--query q2] [--logs]     metrics, results and logs of a stored run
    python nasa_cli.py compare 12 13 14                  compare stored runs
    python nasa_cli.py verify 12                         check a stored run against the reference oracle
"""
import argparse
import os
import sys
import threading
from pathlib import Path

ENGINE = Path(__file__).resolve().parent.parent / "Engine"
sys.path.insert(0, str(ENGINE))

from tabulate import tabulate  # noqa: E402

from orchestrator import availability, history  # noqa: E402
from orchestrator.config import data_directory, load_config, official_files  # noqa: E402
from orchestrator.engine import RunBusy, execute_run  # noqa: E402
from orchestrator.logbus import RunLog  # noqa: E402
from orchestrator.runner import PIPELINES, QUERY_NAMES  # noqa: E402

LABELS = {"mongodb": "MongoDB", "mapreduce": "Hadoop MapReduce", "pig": "Apache Pig", "hive": "Apache Hive"}
QUERY_TITLES = {"q1_daily_traffic": "Query 1: Daily Traffic Summary",
                "q2_top_resources": "Query 2: Top 20 Requested Resources",
                "q3_hourly_errors": "Query 3: Hourly Error Analysis"}
SHORT = {"q1": "q1_daily_traffic", "q2": "q2_top_resources", "q3": "q3_hourly_errors"}

if os.name == "nt":
    os.system("")      # enable ANSI colours in the Windows console
# The engine redirects sys.stdout into the run log while a run is active, so the live log printer
# must write to the real console stream captured here (otherwise it would feed itself).
CONSOLE = sys.stdout
USE_COLOUR = CONSOLE.isatty()
COLOURS = {"INFO": "\033[36m", "WARNING": "\033[33m", "ERROR": "\033[31m", "SUCCESS": "\033[32m"}


def paint(text, level):
    return "%s%s\033[0m" % (COLOURS[level], text) if USE_COLOUR and level in COLOURS else text


def print_entry(entry):
    stamp = entry["ts"].strftime("%H:%M:%S.%f")[:-3]
    print("%s %s %s" % (stamp, paint("[%-7s]" % entry["level"], entry["level"]), entry["message"]),
          file=CONSOLE, flush=True)


# ---------------------------------------------------------------------------------- views
def show_availability():
    rows = []
    mysql = availability.check_mysql()
    rows.append(["MySQL", "available" if mysql["available"] else "NOT available", mysql["detail"]])
    for item in availability.check_all():
        rows.append([LABELS[item["name"]], "available" if item["available"] else "NOT available", item["detail"]])
    print(tabulate(rows, headers=["Component", "Status", "Detail"], tablefmt="psql"))
    return {r[0]: r[1] == "available" for r in rows}


def fmt_run_rows(runs):
    return [[r["run_id"], LABELS.get(r["pipeline_name"], r["pipeline_name"]), r["status"], r["batch_size"],
             r["total_records"], r["malformed_records"], r["total_batches"], "%.2f" % r["runtime_seconds"],
             str(r["started_at"])[:19]] for r in runs]


RUN_HEADERS = ["Run", "Backend", "Status", "Batch size", "Records", "Malformed", "Batches", "Runtime (s)",
               "Started"]


def show_runs(pipeline=None):
    runs = history.list_runs(pipeline=pipeline, limit=50)
    if not runs:
        print("No runs stored yet.")
        return
    print(tabulate(fmt_run_rows(runs), headers=RUN_HEADERS, tablefmt="psql"))


def show_metrics(run_id):
    run = history.get_run(run_id)
    if run is None:
        print("Run %s does not exist." % run_id)
        return False
    print(tabulate([
        ["Run ID", run["run_id"]], ["Backend", LABELS.get(run["pipeline_name"], run["pipeline_name"])],
        ["Status", run["status"]], ["Batch size (B)", run["batch_size"]],
        ["Total records", run["total_records"]], ["Malformed records", run["malformed_records"]],
        ["Total batches (non-empty)", run["total_batches"]], ["Average batch size", "%.1f" % run["avg_batch_size"]],
        ["Started", run["started_at"]], ["Finished", run["finished_at"]],
        ["Total runtime (s)", "%.3f" % run["runtime_seconds"]],
    ], tablefmt="psql"))
    if run["stages"]:
        print("\nRuntime per query / stage (seconds)")
        print(tabulate([[s["stage_name"], "%.6f" % s["runtime_seconds"], s["output_rows"]] for s in run["stages"]],
                       headers=["stage", "runtime_seconds", "output_rows"], tablefmt="psql"))
    if run["batches"]:
        print("\nPer-batch statistics (%d batches, first and last 4 shown)" % len(run["batches"]))
        batches = run["batches"]
        shown = batches if len(batches) <= 8 else batches[:4] + [None] + batches[-4:]
        print(tabulate([["...", "...", "..."] if b is None else [b["batch_id"], b["record_count"], b["malformed_count"]]
                        for b in shown], headers=["batch_id", "record_count", "malformed_count"], tablefmt="psql"))
    return True


def show_query(run_id, name, limit=20, show_all=False):
    rows = history.get_query(run_id, name)
    print("\n=== %s (run %s) ===" % (QUERY_TITLES[name], run_id))
    if not rows:
        print("(no rows stored for this run)")
        return
    shown = rows if show_all else rows[:limit]
    for r in shown:
        if "error_rate" in r:
            r["error_rate"] = "%.6f" % r["error_rate"]
    print(tabulate(shown, headers="keys", tablefmt="psql", intfmt=","))
    if len(shown) < len(rows):
        print("... %d of %d rows shown" % (len(shown), len(rows)))


def show_logs(run_id, tail=None):
    logs = history.get_logs(run_id)
    if not logs:
        print("No stored log for run %s." % run_id)
        return
    for entry in (logs[-tail:] if tail else logs):
        print("%s [%-7s] %s" % (str(entry["logged_at"])[11:23], entry["level"], entry["message"]))


def show_comparison(run_ids):
    comp = history.compare(run_ids)
    rows = []
    for r in comp["runs"]:
        eq = r["equivalent_to_first"]
        rows.append([r["run_id"], LABELS.get(r["pipeline_name"], r["pipeline_name"]), r["status"], r["batch_size"],
                     r["total_records"], r["malformed_records"], r["total_batches"], "%.1f" % r["avg_batch_size"],
                     "%.2f" % r["runtime_seconds"],
                     "n/a" if eq is None else ("identical" if all(eq.values()) else "DIFFERENT")])
    print(tabulate(rows, headers=["Run", "Backend", "Status", "B", "Records", "Malformed", "Batches", "Avg batch",
                                  "Runtime (s)", "Results vs first"], tablefmt="psql"))
    stage_names = ["load", "parse", "q1_daily_traffic", "q2_top_resources", "q3_hourly_errors", "result_load"]
    print("\nStage runtimes (seconds)")
    print(tabulate([[r["run_id"], LABELS.get(r["pipeline_name"], r["pipeline_name"])] +
                    ["%.2f" % r["stages"].get(s, 0) if s in r["stages"] else "-" for s in stage_names]
                    for r in comp["runs"]], headers=["Run", "Backend"] + stage_names, tablefmt="psql"))
    if not comp["same_dataset_and_batch_size"]:
        print("\nWARNING: these runs do not use the same dataset size and batch size - runtimes are not comparable.")
    else:
        print("\nThe runs use the same dataset size and batch size.")


# ---------------------------------------------------------------------------------- run
def run_pipeline(pipeline, batch_size, files=None, data_dir=None):
    """Start a run and show the real backend log live. Ctrl+C cancels the run and stops the backend job."""
    log = RunLog(listener=print_entry)
    cancel = threading.Event()
    holder = {}

    def worker():
        try:
            holder["result"] = execute_run(pipeline, batch_size, files=files, data_dir=data_dir, log=log, cancel=cancel)
        except (RunBusy, ValueError) as exc:
            holder["error"] = str(exc)
        except Exception as exc:                       # never lose the reason a run could not start
            holder["error"] = "%s: %s" % (exc.__class__.__name__, exc)

    thread = threading.Thread(target=worker, daemon=True)
    thread.start()
    while thread.is_alive():
        try:
            thread.join(0.3)
        except KeyboardInterrupt:
            if not cancel.is_set():
                cancel.set()
                print(paint("Cancelling - stopping the running backend job ...", "WARNING"))
    if "error" in holder:
        print(paint("[ERROR] %s" % holder["error"], "ERROR"))
        return None
    result = holder["result"]
    print()
    if result["status"] == "success":
        print(tabulate([
            ["Run ID", result["run_id"]], ["Backend", LABELS[result["pipeline"]]], ["Total records", result["total_records"]],
            ["Malformed records", result["malformed_records"]], ["Batches", result["total_batches"]],
            ["Average batch size", "%.1f" % result["avg_batch_size"]],
            ["Overall runtime (s)", "%.3f" % result["runtime_seconds"]], ["MySQL loading", "committed"]],
            tablefmt="psql"))
        print(tabulate([[s["name"], "%.3f" % s["seconds"], s["rows"], "done"] for s in result["stages"]],
                       headers=["stage", "seconds", "rows", "status"], tablefmt="psql"))
        print("Open the results with:  show %d   (menu option 6)" % result["run_id"])
    else:
        print(paint("Run %s: %s (stored as run %s; the partial log is saved)"
                    % (result["status"].upper(), result.get("error", ""), result["run_id"]), "ERROR"))
    return result


# ---------------------------------------------------------------------------------- interactive menu
class Session:
    def __init__(self):
        self.pipeline = None
        self.batch_size = 50000
        self.data_dir = None
        self.files = None
        self.last_run = None

    def dataset_text(self):
        if self.files:
            return ", ".join(self.files)
        return ", ".join(str(f) for f in official_files(self.data_dir))


def ask(prompt, default=None):
    text = input("%s%s: " % (prompt, " [%s]" % default if default not in (None, "") else "")).strip()
    return text or (default if default is not None else "")


def ask_int(prompt, default=None):
    while True:
        text = ask(prompt, default)
        try:
            return int(text)
        except ValueError:
            print("Please enter a whole number.")


def choose_backend(session):
    print("\nSelect exactly one execution backend:")
    for i, name in enumerate(PIPELINES, 1):
        note = "  (Phase 1 foundation)" if name == "mongodb" else ""
        print("  %d) %s%s" % (i, LABELS[name], note))
    answer = ask("Enter 1-%d" % len(PIPELINES))
    if answer.isdigit() and 1 <= int(answer) <= len(PIPELINES):
        session.pipeline = PIPELINES[int(answer) - 1]
        check = availability.check_backend(session.pipeline)
        print("Selected %s - %s: %s" % (LABELS[session.pipeline],
                                        "available" if check["available"] else "NOT available", check["detail"]))
    else:
        print("No change.")


def configure_dataset(session):
    cfg = load_config()
    print("\nDataset: %s" % session.dataset_text())
    print("  1) Use the official Jul95 + Aug95 archives from a folder")
    print("  2) Give explicit input files (processed in the given order)")
    choice = ask("Enter 1-2 (blank = keep)")
    if choice == "1":
        folder = ask("Folder holding NASA_access_log_Jul95.gz and NASA_access_log_Aug95.gz", str(data_directory()))
        session.data_dir, session.files = folder, None
    elif choice == "2":
        raw = ask("Files separated by ';'")
        session.files = [p.strip() for p in raw.split(";") if p.strip()] or None
    missing = [str(f) for f in ([Path(p) for p in session.files] if session.files else official_files(session.data_dir))
               if not Path(f).exists()]
    if missing:
        print("WARNING: not found: %s" % ", ".join(missing))


def interactive():
    session = Session()
    try:                                   # reopening the CLI continues from the latest stored run
        latest = history.list_runs(limit=1)
        if latest:
            session.last_run = latest[0]["run_id"]
            print("Latest stored run: #%d (%s, %s). Use option 8 for the full history."
                  % (latest[0]["run_id"], LABELS.get(latest[0]["pipeline_name"]), latest[0]["status"]))
    except Exception:
        pass
    while True:
        print("\n" + "=" * 64)
        print(" NASA Web Server Log Analytics - Unified Multi-Pipeline ETL")
        print("=" * 64)
        print(" Backend : %s" % (LABELS[session.pipeline] if session.pipeline else "(none selected)"))
        print(" Dataset : %s" % session.dataset_text())
        print(" Batch B : %d" % session.batch_size)
        print("-" * 64)
        left = ["1) Select backend", "2) Dataset configuration", "3) Batch-size configuration",
                "4) Check backend availability", "5) Execute selected backend", "6) Query results of a run"]
        right = ["7) Run metrics / details", "8) Previous runs (history)", "9) Compare runs",
                 "10) Verify a run against the reference", "11) View stored logs of a run", ""]
        for a, b in zip(left, right):
            print(" %-32s %s" % (a, b))
        print(" 0) Exit")
        choice = ask("Choice")
        try:
            if choice == "1":
                choose_backend(session)
            elif choice == "2":
                configure_dataset(session)
            elif choice == "3":
                size = ask_int("Batch size (records per batch)", session.batch_size)
                if size < 1:
                    print("Batch size must be at least 1.")
                else:
                    session.batch_size = size
            elif choice == "4":
                show_availability()
            elif choice == "5":
                if not session.pipeline:
                    print("Select a backend first (option 1).")
                    continue
                check = availability.check_backend(session.pipeline)
                if not check["available"]:
                    print("%s is NOT available: %s" % (LABELS[session.pipeline], check["detail"]))
                    if ask("Run anyway (it will be recorded as a failed run)? y/N", "N").lower() != "y":
                        continue
                result = run_pipeline(session.pipeline, session.batch_size, session.files, session.data_dir)
                if result and result.get("run_id"):
                    session.last_run = result["run_id"]
            elif choice == "6":
                run_id = ask_int("Run ID", session.last_run)
                which = ask("Query q1 / q2 / q3 / all", "all")
                names = QUERY_NAMES if which == "all" else [SHORT.get(which, which)]
                for name in names:
                    show_query(run_id, name, show_all=ask("Show all rows? y/N", "N").lower() == "y"
                               if name != "q2_top_resources" and which != "all" else False)
            elif choice == "7":
                show_metrics(ask_int("Run ID", session.last_run))
            elif choice == "8":
                show_runs()
            elif choice == "9":
                ids = [int(x) for x in ask("Run IDs separated by spaces").split() if x.isdigit()]
                if len(ids) >= 2:
                    show_comparison(ids)
                else:
                    print("Enter at least two run IDs.")
            elif choice == "10":
                result = history.verify_against_oracle(ask_int("Run ID", session.last_run), session.files)
                print(result["output"])
            elif choice == "11":
                show_logs(ask_int("Run ID", session.last_run))
            elif choice in ("0", "q", "exit"):
                print("Bye.")
                return
            else:
                print("Unknown choice.")
        except EOFError:
            return
        except Exception as exc:
            print(paint("[ERROR] %s: %s" % (exc.__class__.__name__, exc), "ERROR"))


# ---------------------------------------------------------------------------------- sub-commands
def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="command")
    sub.add_parser("check", help="show backend availability")
    p_run = sub.add_parser("run", help="execute one backend")
    p_run.add_argument("--pipeline", required=True, choices=PIPELINES)
    p_run.add_argument("--batch-size", type=int, default=50000)
    p_run.add_argument("--files", nargs="+")
    p_run.add_argument("--data-dir")
    p_runs = sub.add_parser("runs", help="list stored runs")
    p_runs.add_argument("--pipeline", choices=PIPELINES)
    p_show = sub.add_parser("show", help="metrics, results and logs of a stored run")
    p_show.add_argument("run_id", type=int)
    p_show.add_argument("--query", choices=["q1", "q2", "q3", "all"], default="all")
    p_show.add_argument("--all", action="store_true", help="show every result row")
    p_show.add_argument("--logs", action="store_true")
    p_cmp = sub.add_parser("compare", help="compare stored runs")
    p_cmp.add_argument("run_ids", type=int, nargs="+")
    p_ver = sub.add_parser("verify", help="check a stored run against the reference oracle")
    p_ver.add_argument("run_id", type=int)
    p_ver.add_argument("--files", nargs="+")
    args = ap.parse_args(argv)

    if args.command is None:
        interactive()
    elif args.command == "check":
        show_availability()
    elif args.command == "run":
        result = run_pipeline(args.pipeline, args.batch_size, args.files, args.data_dir)
        sys.exit(0 if result and result["status"] == "success" else 1)
    elif args.command == "runs":
        show_runs(args.pipeline)
    elif args.command == "show":
        if show_metrics(args.run_id):
            for name in (QUERY_NAMES if args.query == "all" else [SHORT[args.query]]):
                show_query(args.run_id, name, show_all=args.all)
            if args.logs:
                print("\n=== Execution log ===")
                show_logs(args.run_id)
    elif args.command == "compare":
        show_comparison(args.run_ids)
    elif args.command == "verify":
        result = history.verify_against_oracle(args.run_id, args.files)
        print(result["output"])
        sys.exit(0 if result["passed"] else 1)


if __name__ == "__main__":
    main()
