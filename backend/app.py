"""Web API for the unified NASA log analytics platform.

A thin layer over the SAME engine, MySQL layer and history functions the CLI uses (the Engine folder next to this one):
  * POST /api/runs starts a real run of exactly one backend (only one run at a time)
  * GET  /api/live/stream streams the real run log and stage events (Server-Sent Events)
  * everything else reads stored results, metrics and logs back from MySQL
No ETL logic lives here and nothing is simulated.

    uvicorn app:app --port 8000        (from the backend folder)
"""
import csv
import io
import json
import sys
import threading
import time
from pathlib import Path

_here = Path(__file__).resolve()
ENGINE = next((p / "Engine" for p in _here.parents if (p / "Engine" / "orchestrator").is_dir()), _here.parents[2] / "Engine")
FRONTEND_DIST = Path(__file__).resolve().parent.parent / "frontend" / "dist"
sys.path.insert(0, str(ENGINE))

from fastapi import FastAPI, HTTPException, Query  # noqa: E402
from fastapi.responses import PlainTextResponse, Response, StreamingResponse  # noqa: E402
from fastapi.staticfiles import StaticFiles  # noqa: E402
from pydantic import BaseModel  # noqa: E402

from orchestrator import availability, history  # noqa: E402
from orchestrator.config import load_config, official_files  # noqa: E402
from orchestrator.engine import RunBusy, execute_run  # noqa: E402
from orchestrator.logbus import RunLog  # noqa: E402
from orchestrator.runner import PIPELINES, QUERY_NAMES  # noqa: E402

app = FastAPI(title="NASA Web Server Log Analytics", version="1.0")

BACKEND_INFO = {
    "mongodb": {"label": "MongoDB", "phase": "Phase 1 foundation",
                "description": "Document store. Parsing, batching and the three queries run as MongoDB aggregation pipelines."},
    "mapreduce": {"label": "Hadoop MapReduce", "phase": "Phase 2",
                  "description": "Hand-written Java MapReduce jobs on HDFS and YARN (ingest, parse, three query jobs)."},
    "pig": {"label": "Apache Pig", "phase": "Phase 2",
            "description": "Pig Latin scripts with a Java parsing UDF, executed by Apache Pig (in a Docker container, or locally with PIG_LOCAL=1)."},
    "hive": {"label": "Apache Hive", "phase": "Phase 2",
             "description": "HiveQL on HiveServer2: external table over the raw lines, regex parsing and SQL aggregations."},
}


# ------------------------------------------------------------------------- live run state
class Live:
    """Events of the most recent run (kept so a reloaded page can replay the full log)."""

    def __init__(self):
        self.cond = threading.Condition()
        self.events = []
        self.active = False
        self.cancel = threading.Event()
        self.pipeline = None
        self.started = None

    def reset(self, pipeline):
        with self.cond:
            self.events = []
            self.active = True
            self.cancel = threading.Event()
            self.pipeline = pipeline
            self.started = time.time()

    def push(self, event):
        with self.cond:
            event["id"] = len(self.events) + 1
            self.events.append(event)
            self.cond.notify_all()

    def snapshot(self):
        with self.cond:
            events = list(self.events)
            active = self.active
            pipeline = self.pipeline
            started = self.started
        stages, metrics, queries, done, last_batch = {}, {}, {}, None, None
        for ev in events:
            kind = ev["type"]
            if kind == "stage":
                stages[ev["name"]] = {"state": ev["state"], "seconds": ev.get("seconds"), "rows": ev.get("rows")}
            elif kind == "metrics":
                metrics = ev
            elif kind == "query":
                queries[ev["name"]] = ev["rows"]
            elif kind == "done":
                done = ev
            elif kind == "log" and ev["message"].startswith("Batch "):
                last_batch = ev["message"].split(":")[0].replace("Batch ", "")
        return {"active": active, "pipeline": pipeline, "started": started, "event_count": len(events),
                "stages": stages, "metrics": {k: v for k, v in metrics.items() if k not in ("id", "type")},
                "queries": queries, "current_batch": last_batch,
                "done": {k: v for k, v in done.items() if k not in ("id", "type")} if done else None}


live = Live()


class RunRequest(BaseModel):
    pipeline: str
    batch_size: int = 50000
    data_dir: str | None = None
    files: list[str] | None = None


def _log_listener(entry):
    live.push({"type": "log", "ts": entry["ts"].isoformat(timespec="milliseconds"),
               "level": entry["level"], "message": entry["message"]})


def _run_thread(req):
    log = RunLog(listener=_log_listener)
    try:
        execute_run(req.pipeline, req.batch_size, files=req.files, data_dir=req.data_dir, log=log,
                    cancel=live.cancel, on_event=lambda ev: live.push(dict(ev)))
    except RunBusy as exc:
        _log_listener({"ts": __import__("datetime").datetime.now(), "level": "ERROR", "message": str(exc)})
        live.push({"type": "done", "status": "refused", "pipeline": req.pipeline, "run_id": None, "error": str(exc)})
    except Exception as exc:
        _log_listener({"ts": __import__("datetime").datetime.now(), "level": "ERROR",
                       "message": "%s: %s" % (exc.__class__.__name__, exc)})
        live.push({"type": "done", "status": "failed", "pipeline": req.pipeline, "run_id": None, "error": str(exc)})
    finally:
        with live.cond:
            live.active = False
        live.push({"type": "end"})


@app.post("/api/runs", status_code=202)
def start_run(req: RunRequest):
    if req.pipeline not in PIPELINES:
        raise HTTPException(400, "unknown backend '%s'" % req.pipeline)
    if req.batch_size < 1:
        raise HTTPException(400, "batch size must be >= 1")
    files = [Path(f) for f in req.files] if req.files else official_files(req.data_dir)
    missing = [str(f) for f in files if not Path(f).exists()]
    if missing:
        raise HTTPException(400, "input file not found: %s" % ", ".join(missing))
    with live.cond:
        if live.active:
            raise HTTPException(409, "a run is already active - wait for it to finish or cancel it")
    live.reset(req.pipeline)
    threading.Thread(target=_run_thread, args=(req,), daemon=True).start()
    return {"started": True, "pipeline": req.pipeline}


@app.post("/api/live/cancel")
def cancel_run():
    if not live.active:
        raise HTTPException(409, "no run is active")
    live.cancel.set()      # the engine's watcher thread stops the running backend job and logs it
    return {"cancelling": True}


@app.get("/api/live")
def live_state():
    return live.snapshot()


@app.get("/api/live/stream")
def live_stream(after: int = 0):
    """Server-Sent Events: every log line and stage event of the current run, from event id `after`."""
    def generate():
        last = after
        while True:
            with live.cond:
                if len(live.events) <= last:
                    live.cond.wait(timeout=15)
                batch = live.events[last:]
            if not batch:
                yield ": keep-alive\n\n"
                continue
            for ev in batch:
                last = ev["id"]
                yield "id: %d\ndata: %s\n\n" % (ev["id"], json.dumps(ev))
            if batch[-1]["type"] == "end":
                return
    return StreamingResponse(generate(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


# ------------------------------------------------------------------------- configuration and status
_availability_cache = {"at": 0.0, "data": None}


@app.get("/api/backends")
def backends(refresh: bool = False):
    if refresh or _availability_cache["data"] is None or time.time() - _availability_cache["at"] > 20:
        _availability_cache["data"] = {c["name"]: c for c in availability.check_all()}
        _availability_cache["at"] = time.time()
    return [{"name": name, **BACKEND_INFO[name], "available": _availability_cache["data"][name]["available"],
             "detail": _availability_cache["data"][name]["detail"]} for name in PIPELINES]


@app.get("/api/config")
def config():
    cfg = load_config()
    files = official_files()
    quick = ENGINE / "tests" / "fixtures" / "edge_cases.log"
    return {"default_batch_size": 50000, "mysql": availability.check_mysql(cfg),
            "dataset": {"directory": str(files[0].parent), "files": [{"path": str(f), "exists": f.exists()} for f in files]},
            # small file for fast tests: 106 lines, 10 of them malformed (the project's edge-case fixture)
            "quick_test": {"path": str(quick), "exists": quick.exists(), "lines": 106, "default_batch_size": 10},
            "queries": list(QUERY_NAMES)}


@app.get("/api/summary")
def summary():
    return history.summary()


# ------------------------------------------------------------------------- stored runs (MySQL)
@app.get("/api/runs")
def runs(pipeline: str | None = None, status: str | None = None, limit: int = 200):
    return history.list_runs(pipeline=pipeline, status=status, limit=limit)


@app.get("/api/runs/{run_id}")
def run_detail(run_id: int):
    run = history.get_run(run_id)
    if run is None:
        raise HTTPException(404, "run %d not found" % run_id)
    return run


def _query_name(short):
    names = {"q1": "q1_daily_traffic", "q2": "q2_top_resources", "q3": "q3_hourly_errors"}
    name = names.get(short, short)
    if name not in QUERY_NAMES:
        raise HTTPException(404, "unknown query '%s'" % short)
    return name


# The .csv route must be registered first: "{query}" would otherwise also match "q1.csv".
@app.get("/api/runs/{run_id}/results/{query}.csv")
def run_results_csv(run_id: int, query: str):
    name = _query_name(query)
    rows = history.get_query(run_id, name)
    buf = io.StringIO()
    if rows:
        writer = csv.DictWriter(buf, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    return Response(buf.getvalue(), media_type="text/csv",
                    headers={"Content-Disposition": 'attachment; filename="run%d_%s.csv"' % (run_id, name)})


@app.get("/api/runs/{run_id}/results/{query}")
def run_results(run_id: int, query: str):
    return history.get_query(run_id, _query_name(query))


@app.get("/api/runs/{run_id}/logs")
def run_logs(run_id: int):
    return history.get_logs(run_id)


@app.get("/api/runs/{run_id}/logs.txt")
def run_logs_text(run_id: int):
    text = "\n".join("%s [%s] %s" % (e["logged_at"], e["level"], e["message"]) for e in history.get_logs(run_id))
    return PlainTextResponse(text + "\n", headers={"Content-Disposition": 'attachment; filename="run%d.log"' % run_id})


@app.post("/api/runs/{run_id}/verify")
def verify_run(run_id: int):
    run = history.get_run(run_id)
    if run is None:
        raise HTTPException(404, "run %d not found" % run_id)
    files = None
    if run.get("config"):
        files = json.loads(run["config"]["dataset_files"])
    return history.verify_against_oracle(run_id, files)


@app.get("/api/runs/{run_id}/acceptance")
def acceptance(run_id: int):
    try:
        return history.acceptance_checks(run_id)
    except ValueError as exc:
        raise HTTPException(404, str(exc))


@app.get("/api/compare")
def compare(ids: str = Query(..., description="comma separated run ids")):
    try:
        run_ids = [int(x) for x in ids.split(",") if x.strip()]
        if len(run_ids) < 2:
            raise ValueError("choose at least two runs")
        return history.compare(run_ids)
    except ValueError as exc:
        raise HTTPException(400, str(exc))


# ------------------------------------------------------------------------- built web UI
if FRONTEND_DIST.exists():
    app.mount("/", StaticFiles(directory=str(FRONTEND_DIST), html=True), name="ui")
