"""Read side of the single MySQL database: run history, results, logs and comparison.

MySQL is the source of truth; nothing is cached or written anywhere else. Results returned here are the
rows stored by the runs (never recomputed). Everything is JSON-safe (dates / decimals are converted).
"""
import datetime as dt
import decimal
import subprocess
import sys
from pathlib import Path

import pymysql
import pymysql.cursors

from orchestrator.config import load_config
from orchestrator.db_loader import ResultStore

ROOT = Path(__file__).resolve().parent.parent

QUERY_SQL = {
    "q1_daily_traffic": ("SELECT log_date, status_code, request_count, total_bytes FROM q1_daily_traffic"
                         " WHERE run_id=%s ORDER BY log_date, status_code"),
    "q2_top_resources": ("SELECT rank_no, resource_path, request_count, total_bytes, distinct_host_count"
                         " FROM q2_top_resources WHERE run_id=%s ORDER BY rank_no"),
    "q3_hourly_errors": ("SELECT log_date, log_hour, error_request_count, total_request_count, error_rate,"
                         " distinct_error_hosts FROM q3_hourly_errors WHERE run_id=%s ORDER BY log_date, log_hour"),
}


def _clean(value):
    if isinstance(value, dt.datetime):
        return value.isoformat(sep=" ", timespec="milliseconds")
    if isinstance(value, (dt.date, dt.time)):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return float(value)
    return value


def _rows(sql, params=()):
    con = ResultStore(load_config()).connect()
    try:
        with con.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute(sql, params)
            return [{k: _clean(v) for k, v in row.items()} for row in cur.fetchall()]
    finally:
        con.close()


def list_runs(pipeline=None, status=None, limit=200):
    """Every stored run, newest first. All runs are kept in MySQL automatically."""
    where, params = [], []
    if pipeline:
        where.append("pipeline_name=%s")
        params.append(pipeline)
    if status:
        where.append("status=%s")
        params.append(status)
    sql = ("SELECT run_id, pipeline_name, batch_size, total_records, malformed_records,"
           " total_batches, avg_batch_size, started_at, finished_at, runtime_seconds, status"
           " FROM pipeline_runs"
           + (" WHERE " + " AND ".join(where) if where else "")
           + " ORDER BY run_id DESC LIMIT %d" % int(limit))
    return _rows(sql, params)


def get_run(run_id):
    runs = _rows("SELECT * FROM pipeline_runs WHERE run_id=%s", (run_id,))
    if not runs:
        return None
    run = runs[0]
    run["batches"] = _rows("SELECT batch_id, record_count, malformed_count FROM run_batches"
                           " WHERE run_id=%s ORDER BY batch_id", (run_id,))
    order = ["load", "parse", "q1_daily_traffic", "q2_top_resources", "q3_hourly_errors", "result_load"]
    stages = _rows("SELECT stage_name, runtime_seconds, output_rows FROM stage_metrics WHERE run_id=%s", (run_id,))
    run["stages"] = sorted(stages, key=lambda s: order.index(s["stage_name"]) if s["stage_name"] in order else 99)
    cfg = _rows("SELECT dataset_files, config_json FROM run_config WHERE run_id=%s", (run_id,))
    run["config"] = cfg[0] if cfg else None
    return run


def get_query(run_id, query_name):
    if query_name not in QUERY_SQL:
        raise ValueError("unknown query '%s'" % query_name)
    return _rows(QUERY_SQL[query_name], (run_id,))


def get_logs(run_id):
    return _rows("SELECT seq, logged_at, level, message FROM run_logs WHERE run_id=%s ORDER BY seq", (run_id,))


def summary():
    totals = _rows("SELECT COUNT(*) AS total_runs, COALESCE(SUM(status='success'),0) AS successful_runs,"
                   " COALESCE(SUM(status='failed'),0) AS failed_runs FROM pipeline_runs")[0]
    for key in ("total_runs", "successful_runs", "failed_runs"):
        totals[key] = int(totals[key])
    totals["per_backend"] = {r["pipeline_name"]: r["n"] for r in _rows(
        "SELECT pipeline_name, COUNT(*) AS n FROM pipeline_runs GROUP BY pipeline_name")}
    last = _rows("SELECT run_id, pipeline_name, status, started_at, runtime_seconds FROM pipeline_runs"
                 " ORDER BY run_id DESC LIMIT 1")
    totals["last_run"] = last[0] if last else None
    totals["recent_runs"] = list_runs(limit=5)
    return {k: _clean(v) for k, v in totals.items()}


def _same_rows(a, b, tol=1e-9):
    if len(a) != len(b):
        return False
    for ra, rb in zip(a, b):
        for key, va in ra.items():
            vb = rb.get(key)
            if isinstance(va, float) or isinstance(vb, float):
                if va is None or vb is None or abs(float(va) - float(vb)) > tol:
                    return False
            elif va != vb:
                return False
    return True


def compare(run_ids):
    """Side-by-side comparison of runs: timing, totals and whether the query outputs are identical.
    Result equivalence is judged against the first run in the list (error_rate within 1e-9)."""
    runs = []
    for rid in run_ids:
        run = get_run(rid)
        if run is None:
            raise ValueError("run %s does not exist" % rid)
        runs.append(run)
    base = None
    results = {}
    for run in runs:
        rid = run["run_id"]
        results[rid] = {q: (get_query(rid, q) if run["status"] == "success" else []) for q in QUERY_SQL}
        if base is None and run["status"] == "success":
            base = rid
    comparison = []
    for run in runs:
        rid = run["run_id"]
        entry = {"run_id": rid, "pipeline_name": run["pipeline_name"], "status": run["status"],
                 "batch_size": run["batch_size"], "total_records": run["total_records"],
                 "malformed_records": run["malformed_records"], "total_batches": run["total_batches"],
                 "avg_batch_size": run["avg_batch_size"], "runtime_seconds": run["runtime_seconds"],
                 "stages": {s["stage_name"]: s["runtime_seconds"] for s in run["stages"]}}
        if run["status"] != "success" or base is None:
            entry["equivalent_to_first"] = None
        elif rid == base:
            entry["equivalent_to_first"] = {q: True for q in QUERY_SQL}
        else:
            entry["equivalent_to_first"] = {
                q: _same_rows(_strip(results[base][q]), _strip(results[rid][q])) for q in QUERY_SQL}
        comparison.append(entry)
    same_inputs = len({(r["batch_size"], r["total_records"]) for r in runs if r["status"] == "success"}) <= 1
    return {"runs": comparison, "same_dataset_and_batch_size": same_inputs, "reference_run": base}


def _strip(rows):
    return rows


def verify_against_oracle(run_id, files=None):
    """Run the original scripts/compare_results.py (independent reference oracle) for one stored run.
    Returns {'passed': bool, 'output': str}."""
    cmd = [sys.executable, str(ROOT / "scripts" / "compare_results.py"), "--run-id", str(run_id)]
    if files:
        cmd += ["--files"] + [str(f) for f in files]
    proc = subprocess.run(cmd, capture_output=True, text=True, cwd=str(ROOT))
    return {"passed": proc.returncode == 0, "output": (proc.stdout + proc.stderr).strip()}


def acceptance_checks(run_id):
    """The established full-dataset acceptance values (regression checks) for a stored run."""
    run = get_run(run_id)
    if run is None:
        raise ValueError("run %s does not exist" % run_id)
    q1 = get_query(run_id, "q1_daily_traffic")
    q2 = get_query(run_id, "q2_top_resources")
    q3 = get_query(run_id, "q3_hourly_errors")

    def check(label, actual, expected):
        return {"check": label, "actual": actual, "expected": expected, "ok": actual == expected}

    checks = [
        check("total lines", run["total_records"], 3461613),
        check("malformed records", run["malformed_records"], 1),
        check("Q1 rows", len(q1), 295),
        check("Q1 request count sum", sum(r["request_count"] for r in q1), 3461612),
        check("Q1 bytes sum", sum(r["total_bytes"] for r in q1), 65524314915),
        check("Q3 rows", len(q3), 1369),
        check("Q3 error requests", sum(r["error_request_count"] for r in q3), 21247),
        check("Q2 rank 1", (q2[0]["resource_path"], q2[0]["request_count"]) if q2 else None,
              ("/images/NASA-logosmall.gif", 208798)),
        check("Q2 rank 20", (q2[19]["resource_path"], q2[19]["request_count"]) if len(q2) >= 20 else None,
              ("/icons/blank.xbm", 28852)),
    ]
    return {"run_id": run_id, "full_dataset_checks": checks, "all_ok": all(c["ok"] for c in checks)}
