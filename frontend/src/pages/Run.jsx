import { useCallback, useEffect, useRef, useState } from "react";
import { api, fmtInt } from "../api.js";
import { BackendCard } from "../BackendCard.jsx";
import { BACKEND_LABEL, StatusBadge, Terminal } from "../components.jsx";
import { ResultsView } from "../ResultsView.jsx";

const STAGES = [
  ["load", "Load raw input"], ["parse", "Parse and batch"], ["q1_daily_traffic", "Query 1: daily traffic"],
  ["q2_top_resources", "Query 2: top resources"], ["q3_hourly_errors", "Query 3: hourly errors"], ["result_load", "Load results to MySQL"],
];

const INITIAL = { lines: [], stages: {}, metrics: {}, queries: {}, done: null, running: false, startedMs: null, currentBatch: null, pipeline: null, restored: false };

// Form values survive a reload (browser storage may be unavailable, so every access is guarded).
const loadPref = (key, fallback) => { try { return localStorage.getItem(`run.${key}`) ?? fallback; } catch { return fallback; } };
const savePref = (key, value) => { try { localStorage.setItem(`run.${key}`, String(value)); } catch { /* ignore */ } };

function reduce(prev, ev) {
  switch (ev.type) {
    case "log": {
      const next = { ...prev, lines: [...prev.lines, ev] };
      const m = /^Batch (\d+):/.exec(ev.message);
      if (m) next.currentBatch = m[1];
      return next;
    }
    case "stage": return { ...prev, stages: { ...prev.stages, [ev.name]: { state: ev.state, seconds: ev.seconds, rows: ev.rows } } };
    case "metrics": return { ...prev, metrics: ev };
    case "query": return { ...prev, queries: { ...prev.queries, [ev.name]: ev.rows } };
    case "done": return { ...prev, done: ev };
    case "end": return { ...prev, running: false };
    default: return prev;
  }
}

/** Subscribes to the server's live event stream of the current / latest run. */
function useLiveRun() {
  const [state, setState] = useState(INITIAL);
  const lastId = useRef(0);
  const source = useRef(null);

  const connect = useCallback((startedMs, pipeline) => {
    if (source.current) source.current.close();
    lastId.current = 0;
    setState({ ...INITIAL, running: true, startedMs, pipeline });
    const es = new EventSource("/api/live/stream?after=0");
    source.current = es;
    es.onmessage = (m) => {
      const ev = JSON.parse(m.data);
      if (ev.id <= lastId.current) return;       // EventSource reconnects replay from the start: skip seen events
      lastId.current = ev.id;
      setState((prev) => reduce(prev, ev));
      if (ev.type === "end") es.close();
    };
  }, []);

  /** Nothing is running and the server has no live events (e.g. after a restart): show the latest
   *  stored run - its real log, stage timings, totals and results - straight from MySQL. */
  const restore = useCallback(async () => {
    const latest = await api.runs({ limit: 1 });
    if (!latest.length) return;
    const [run, logs] = await Promise.all([api.run(latest[0].run_id), api.logs(latest[0].run_id)]);
    const stages = {}, queries = {};
    for (const s of run.stages) {
      stages[s.stage_name] = { state: "end", seconds: s.runtime_seconds, rows: s.output_rows };
      if (s.stage_name.startsWith("q")) queries[s.stage_name] = s.output_rows;
    }
    const lines = logs.map((l) => ({ ts: l.logged_at, level: l.level, message: l.message }));
    const lastError = [...lines].reverse().find((l) => l.level === "ERROR");
    setState({
      ...INITIAL, lines, stages, queries, pipeline: run.pipeline_name, restored: true,
      metrics: { total_records: run.total_records, malformed_records: run.malformed_records, total_batches: run.total_batches, avg_batch_size: run.avg_batch_size },
      done: { status: run.status, run_id: run.run_id, runtime_seconds: run.runtime_seconds, pipeline: run.pipeline_name, error: run.status === "success" ? undefined : lastError ? lastError.message : run.status },
    });
    return run.pipeline_name;
  }, []);

  useEffect(() => () => source.current && source.current.close(), []);
  return [state, connect, restore];
}

function Elapsed({ startedMs, running, done }) {
  const [now, setNow] = useState(Date.now());
  useEffect(() => {
    if (!running) return undefined;
    const t = setInterval(() => setNow(Date.now()), 250);
    return () => clearInterval(t);
  }, [running]);
  if (done && done.runtime_seconds !== undefined && done.runtime_seconds !== null) return `${Number(done.runtime_seconds).toFixed(2)} s`;
  return startedMs ? `${((now - startedMs) / 1000).toFixed(1)} s` : "-";
}

export default function Run({ params }) {
  const [backends, setBackends] = useState([]);
  const [config, setConfig] = useState(null);
  const [selected, setSelected] = useState(params.backend || loadPref("backend", ""));
  const [batchSize, setBatchSize] = useState(loadPref("batchSize", 50000));
  const [dataDir, setDataDir] = useState(loadPref("dataDir", ""));
  const [dataset, setDataset] = useState(loadPref("dataset", "full"));     // "full" = official logs, "quick" = small test file
  const [error, setError] = useState("");
  const [live, connect, restore] = useLiveRun();

  useEffect(() => { savePref("dataset", dataset); }, [dataset]);
  const chooseDataset = (kind) => {
    setDataset(kind);
    // sensible defaults: many small batches for the 106-line file, 50,000 for the full logs
    if (kind === "quick" && Number(batchSize) > 1000) setBatchSize(10);
    if (kind === "full" && Number(batchSize) <= 1000) setBatchSize(50000);
  };
  useEffect(() => { savePref("backend", selected); }, [selected]);
  useEffect(() => { savePref("batchSize", batchSize); }, [batchSize]);
  useEffect(() => { savePref("dataDir", dataDir); }, [dataDir]);

  const refresh = useCallback((force = false) => {
    api.backends(force).then(setBackends).catch((e) => setError(e.message));
    api.config().then(setConfig).catch((e) => setError(e.message));
  }, []);

  useEffect(() => {
    refresh();
    // After a page reload, re-attach to the run that is active (or replay the latest one).
    api.live().then((s) => {
      if (s.active && s.event_count > 0) {          // a run is in progress: replay its log and follow it live
        connect(s.started ? s.started * 1000 : Date.now(), s.pipeline);
        if (s.pipeline) setSelected(s.pipeline);
      } else {
        restore().then((pipeline) => { if (pipeline) setSelected((cur) => cur || pipeline); }).catch(() => {});
      }
    }).catch(() => {});
  }, [refresh, connect, restore]);

  const current = backends.find((b) => b.name === selected);
  const doneCount = STAGES.filter(([n]) => live.stages[n] && live.stages[n].state === "end").length;
  const runningStage = STAGES.find(([n]) => live.stages[n] && live.stages[n].state === "start");
  const progress = live.done ? 100 : Math.round(((doneCount + (runningStage ? 0.5 : 0)) / STAGES.length) * 100);
  const m = live.metrics;
  const filesOk = config ? config.dataset.files.every((f) => f.exists) : false;

  const start = async () => {
    setError("");
    try {
      const body = { pipeline: selected, batch_size: Number(batchSize) };
      if (dataset === "quick") body.files = [config.quick_test.path];
      else body.data_dir = dataDir || null;
      await api.start(body);
      connect(Date.now(), selected);
    } catch (e) { setError(e.message); }
  };
  const cancel = async () => { try { await api.cancel(); } catch (e) { setError(e.message); } };

  const done = live.done;
  const runId = done && done.run_id;
  const stageState = (n) => (live.stages[n] ? (live.stages[n].state === "end" ? "done" : "running") : "pending");

  return (
    <div className="page">
      <div className="page-head"><div><h1>Run a pipeline</h1><div className="sub">Choose one backend, configure the run and watch the real execution log together with live metrics.</div></div></div>

      <div className="grid cols-4" style={{ marginBottom: 20 }}>
        {backends.map((b) => <BackendCard key={b.name} backend={b} selected={selected === b.name} onAction={() => setSelected(b.name)} />)}
      </div>

      <div className="card card-pad" style={{ marginBottom: 20 }}>
        <div className="row" style={{ alignItems: "flex-end" }}>
          <div className="field"><label>Selected backend</label><div style={{ fontWeight: 700, padding: "8px 0" }}>{current ? current.label : "none selected"}</div></div>
          <div className="field"><label htmlFor="b">Batch size</label><input id="b" type="number" min="1" value={batchSize} onChange={(e) => setBatchSize(e.target.value)} style={{ width: 130 }} /></div>
          <div className="field"><label htmlFor="ds">Dataset</label>
            <select id="ds" value={dataset} onChange={(e) => chooseDataset(e.target.value)}>
              <option value="full">Full NASA logs (3.46M lines)</option>
              <option value="quick">Quick test file (106 lines)</option>
            </select></div>
          {dataset === "full" && <div className="field" style={{ flex: 1, minWidth: 220 }}><label htmlFor="d">Dataset folder (blank = default)</label><input id="d" type="text" placeholder={config ? config.dataset.directory : ""} value={dataDir} onChange={(e) => setDataDir(e.target.value)} /></div>}
          <div className="field"><label>MySQL</label><span className={`badge ${config && config.mysql.available ? "ok" : "bad"}`}>{config ? (config.mysql.available ? "Connected" : "Not connected") : "..."}</span></div>
          <div className="field"><label>Backend</label><span className={`badge ${current && current.available ? "ok" : "bad"}`}>{current ? (current.available ? "Available" : "Unavailable") : "-"}</span></div>
          <button className="btn" onClick={() => refresh(true)}>Re-check</button>
          {live.running ? <button className="btn danger" onClick={cancel}>Cancel run</button>
            : <button className="btn primary" disabled={!selected || !batchSize || Number(batchSize) < 1 || (dataset === "quick" && !(config && config.quick_test.exists))} onClick={start}>Start execution</button>}
        </div>
        <div className="muted" style={{ marginTop: 10, fontSize: 13.5 }}>
          {dataset === "quick"
            ? `Dataset: edge_cases.log (${config && config.quick_test.exists ? "found" : "missing"}), 106 lines with 10 malformed - runs in seconds on MongoDB, under a minute on Hive and Pig, a few minutes on MapReduce.`
            : <>Dataset: {config ? config.dataset.files.map((f) => `${f.path.split(/[\\/]/).pop()} (${f.exists ? "found" : "missing"})`).join(", ") : "..."}
              {!dataDir && config && !filesOk ? " - place the official logs in the dataset folder or enter another folder." : ""}</>}
        </div>
        {current && !current.available && <div className="notice" style={{ marginTop: 12 }}>{current.label} is not available: {current.detail}. You can still start the run; it will be recorded as a failed run with its log.</div>}
        {error && <div className="notice bad" style={{ marginTop: 12 }}>{error}</div>}
      </div>

      {live.restored && done && (
        <div className="notice ok" style={{ marginBottom: 14 }}>Showing the latest stored run (#{done.run_id}) from MySQL: its real log, timings and results. Start a new run to see live output.</div>
      )}
      <div className="live">
        <Terminal lines={live.lines} running={live.running} title={`Live terminal${live.pipeline ? " - " + BACKEND_LABEL[live.pipeline] : ""}`} filename={`${live.pipeline || "run"}.log`} />
        <div className="card card-pad">
          <div className="row"><h2 style={{ margin: 0 }}>Live metrics</h2><span className="spacer" />{done ? <StatusBadge status={done.status} /> : live.running ? <span className="badge warn">running</span> : <span className="badge plain">idle</span>}</div>
          <div className="progress" style={{ margin: "14px 0 6px" }} role="progressbar" aria-valuenow={progress} aria-valuemin={0} aria-valuemax={100}><div style={{ width: `${progress}%` }} /></div>
          <div className="muted" style={{ fontSize: 13.5 }}>{progress}% - {done ? (done.status === "success" ? "complete" : done.status) : runningStage ? `current stage: ${runningStage[1]}` : live.running ? "preparing the backend" : "waiting for a run"}</div>
          <div className="stage-list">
            {STAGES.map(([n, label]) => {
              const st = stageState(n);
              return (
                <div key={n} className={`stage ${st}`}>
                  <span className="ico">{st === "done" ? "✓" : st === "running" ? <span className="spin">◐</span> : "○"}</span>
                  <span>{label}</span>
                  <span className="muted mono">{live.stages[n] && live.stages[n].rows !== undefined && live.stages[n].rows !== null ? `${fmtInt(live.stages[n].rows)} rows` : ""}</span>
                  <span className="mono">{live.stages[n] && live.stages[n].seconds ? `${live.stages[n].seconds.toFixed(2)} s` : ""}</span>
                </div>
              );
            })}
          </div>
          <div className="kv">
            <div><div className="k">Backend</div><div className="v">{live.pipeline ? BACKEND_LABEL[live.pipeline] : "-"}</div></div>
            <div><div className="k">Runtime</div><div className="v"><Elapsed startedMs={live.startedMs} running={live.running} done={done} /></div></div>
            <div><div className="k">Current batch</div><div className="v">{live.currentBatch ?? "-"}</div></div>
            <div><div className="k">Run ID</div><div className="v">{runId ? <a href={`#/results/${runId}`}>#{runId}</a> : "-"}</div></div>
            <div><div className="k">Total records</div><div className="v">{m.total_records !== undefined ? fmtInt(m.total_records) : "-"}</div></div>
            <div><div className="k">Malformed records</div><div className="v">{m.malformed_records !== undefined ? fmtInt(m.malformed_records) : "-"}</div></div>
            <div><div className="k">Batches</div><div className="v">{m.total_batches !== undefined ? fmtInt(m.total_batches) : "-"}</div></div>
            <div><div className="k">Average batch size</div><div className="v">{m.avg_batch_size !== undefined ? Number(m.avg_batch_size).toFixed(1) : "-"}</div></div>
          </div>
          <div style={{ marginTop: 10 }}>
            <div className="k muted" style={{ fontSize: 12, fontWeight: 600, textTransform: "uppercase", letterSpacing: 0.4 }}>Query completion</div>
            <div className="row" style={{ marginTop: 6 }}>
              {[["q1_daily_traffic", "Q1"], ["q2_top_resources", "Q2"], ["q3_hourly_errors", "Q3"]].map(([n, l]) => (
                <span key={n} className={`badge ${live.queries[n] !== undefined ? "ok" : "plain"}`}>{l}{live.queries[n] !== undefined ? ` - ${fmtInt(live.queries[n])} rows` : ""}</span>
              ))}
              <span className={`badge ${live.stages.result_load && live.stages.result_load.state === "end" ? "ok" : "plain"}`}>MySQL{live.stages.result_load && live.stages.result_load.state === "end" ? " loaded" : ""}</span>
            </div>
          </div>
          {done && done.status !== "success" && <div className="notice bad" style={{ marginTop: 12 }}>{done.status === "refused" ? "The run was refused: " : "The run did not complete: "}{done.error}{runId ? ` (stored as run #${runId} with its partial log)` : ""}</div>}
        </div>
      </div>

      {runId && done.status === "success" && (
        <div style={{ marginTop: 28 }}>
          <div className="page-head"><div><h1 style={{ fontSize: 20 }}>Results of run #{runId}</h1><div className="sub">Read back from MySQL after the load stage.</div></div><a className="btn" href={`#/results/${runId}`}>Open full results page</a></div>
          <ResultsView runId={runId} tabs={["q1", "q2", "q3"]} />
        </div>
      )}
    </div>
  );
}
