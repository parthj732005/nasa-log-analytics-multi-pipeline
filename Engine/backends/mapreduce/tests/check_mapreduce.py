#!/usr/bin/env python3
"""Live check of the MapReduce backend against the shared project's reference oracle.

Runs the runner's stages directly (no MySQL needed) and compares totals, every batch, and the
Q1/Q2/Q3 rows with tests/reference_oracle.py (integers exact, error_rate within 1e-9).

    python tests/check_mapreduce.py --project-dir ../../Project            # crafted inputs + fixture
    python tests/check_mapreduce.py --project-dir ../../Project --full     # + both NASA logs (B=50000)

Crafted inputs (three files, B = 4, so batches cross file boundaries): .gz and plain text, CRLF,
a lone CR inside a line, blank lines, duplicates, Latin-1 bytes including NEL (0x85), a final
line without LF, an empty file, '-' and non-numeric bytes, a line without bytes, a wrong-case
month, 1/2/3/4 request tokens, 4xx/5xx statuses, and more than 20 equally frequent paths so the
top-20 tie-break on resource_path is exercised.
"""
import argparse
import gzip
import sys
import tempfile
import time
from pathlib import Path


def crafted_files(folder):
    ok = b'h%d.example - - [0%d/Jul/1995:%02d:%02d:07 -0400] "GET %s HTTP/1.0" %d %s'
    a = [ok % (1, 1, 0, 1, b"/a", 200, b"100") + b"\r\n",
         b"\n",
         ok % (2, 1, 0, 2, b"/caf\xe9\x85x", 404, b"-") + b"\n",              # Latin-1 + NEL in path
         ok % (2, 1, 0, 2, b"/caf\xe9\x85x", 404, b"-") + b"\n",              # duplicate line
         b'h3 - - [01/Jul/1995:00:03:00 -0400] "GET /mid\rcr HTTP/1.0" 200 5\n',  # lone CR inside
         b'h4 - - [01/jul/1995:00:04:00 -0400] "GET /x HTTP/1.0" 200 5\n',    # wrong-case month
         b'h5 - - [01/Jul/1995:00:05:00 -0400] "GET /nobytes HTTP/1.0" 200\n',  # bytes missing
         b'h6 - - [01/Jul/1995:23:59:59 -0400] "GET" 500 abc\n',              # 1 token, bytes abc
         b'h7 - - [02/Jul/1995:01:00:00 -0400] "GET /two" 503 7\n',           # 2 tokens
         b'h8 - - [02/Jul/1995:01:00:00 -0400] "GET /four HTTP/1.0 extra" 403 9\n',  # 4 tokens
         b'h9 - - [02/Jul/1995:01:00:00 -0400] "" 200 1\n',                   # empty request
         b"garbage line\n"]
    b = []
    for i in range(25):                                    # 25 paths x 2 requests: tie at rank 20
        for h in (1, 2):
            b.append(ok % (h, 2, 3, i % 60, b"/p%02d" % (24 - i), 200 if i % 3 else 404, b"%d" % i) + b"\n")
    b.append(ok % (5, 3, 4, 0, b"/a", 200, b"1"))          # last line without LF
    files = [Path(folder, "first.gz"), Path(folder, "empty.log"), Path(folder, "third.log")]
    with gzip.open(files[0], "wb") as fh:
        fh.writelines(a)
    files[1].write_bytes(b"")
    files[2].write_bytes(b"".join(b))
    return files


def diff(name, expected, actual, tol=1e-9):
    problems = []
    if len(expected) != len(actual):
        problems.append("%s: expected %d rows, got %d" % (name, len(expected), len(actual)))
    for i, (e, a) in enumerate(zip(expected, actual)):
        for k, ev in e.items():
            av = a.get(k)
            same = abs(ev - av) <= tol if isinstance(ev, float) else ev == av
            if not same:
                problems.append("%s row %d %s: expected %r, got %r" % (name, i + 1, k, ev, av))
                break
    return problems[:10]


def check(label, files, batch_size, compute, factory, cfg):
    print("\n=== %s (B=%d, %d file(s)) ===" % (label, batch_size, len(files)), flush=True)
    t0 = time.perf_counter()
    ref = compute(files, batch_size)
    runner = factory.create("mapreduce", cfg, batch_size)
    try:
        runner.prepare()
        t1 = time.perf_counter()
        lines = runner.load_input(files)
        batches = runner.parse_and_batch()
        q = {name: runner.run_query(name) for name in ("q1_daily_traffic", "q2_top_resources", "q3_hourly_errors")}
        t2 = time.perf_counter()
    finally:
        runner.close()
    problems = []
    if lines != ref["total_records"]:
        problems.append("lines: expected %d, got %d" % (ref["total_records"], lines))
    malformed = sum(b["malformed_count"] for b in batches)
    if malformed != ref["malformed_records"]:
        problems.append("malformed: expected %d, got %d" % (ref["malformed_records"], malformed))
    problems += diff("batches", ref["batches"], batches)
    problems += diff("Q1", ref["q1"], q["q1_daily_traffic"])
    problems += diff("Q2", ref["q2"], q["q2_top_resources"])
    problems += diff("Q3", ref["q3"], q["q3_hourly_errors"])
    print("records %d | malformed %d | batches %d | Q1 %d | Q2 %d | Q3 %d rows | MapReduce %.1f s"
          % (lines, malformed, len(batches), len(q["q1_daily_traffic"]), len(q["q2_top_resources"]),
             len(q["q3_hourly_errors"]), t2 - t1))
    if problems:
        print("FAIL:\n  - " + "\n  - ".join(problems))
        return False
    print("PASS - identical to the reference oracle (reference took %.1f s)" % (t1 - t0))
    return True


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--project-dir", type=Path, default=Path.cwd(), help="shared project folder")
    ap.add_argument("--full", action="store_true", help="also check both official NASA logs")
    ap.add_argument("--batch-size", type=int, default=50000, help="batch size of the --full check")
    ap.add_argument("--data-dir", help="folder with the official .gz files (default: project folder)")
    args = ap.parse_args(argv)
    project = args.project_dir.resolve()
    if not (project / "orchestrator" / "runner.py").is_file():
        ap.error("shared project not found in %s (use --project-dir)" % project)
    sys.path[:0] = [str(project), str(project / "tests")]
    from orchestrator.config import load_config, official_files
    from orchestrator.runner import PipelineFactory
    from reference_oracle import compute

    cfg = load_config()
    results = []
    with tempfile.TemporaryDirectory() as tmp:
        results.append(check("crafted edge cases", crafted_files(tmp), 4, compute, PipelineFactory, cfg))
    results.append(check("shared fixture tests/fixtures/edge_cases.log",
                         [project / "tests" / "fixtures" / "edge_cases.log"], 10, compute, PipelineFactory, cfg))
    if args.full:
        results.append(check("official NASA logs", official_files(args.data_dir), args.batch_size,
                             compute, PipelineFactory, cfg))
    print("\nALL PASS" if all(results) else "\nSOME CHECKS FAILED")
    sys.exit(0 if all(results) else 1)


if __name__ == "__main__":
    main()
