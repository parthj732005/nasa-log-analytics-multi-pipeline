import { useCallback, useEffect, useRef, useState } from "react";
import { api, fmtDate, fmtInt, fmtSec } from "../api.js";
import { BACKEND_COLOR, BACKEND_LABEL, DataTable, StatusBadge } from "../components.jsx";
import { ResultsView } from "../ResultsView.jsx";

const LAST_KEY = "lastOpenedRun";
const readLast = () => { try { return Number(localStorage.getItem(LAST_KEY)) || null; } catch { return null; } };
const writeLast = (id) => { try { localStorage.setItem(LAST_KEY, String(id)); } catch { /* storage may be unavailable */ } };

/** Results and execution history on one page: every stored run on top, the selected run's results below.
 *  Everything comes from MySQL, so the page shows the same runs after a restart or when reopened. */
export default function Results({ runId }) {
  const [runs, setRuns] = useState(null);
  const [error, setError] = useState("");
  const [backend, setBackend] = useState("");
  const [status, setStatus] = useState("");
  const [picked, setPicked] = useState([]);
  const detailRef = useRef(null);

  const load = useCallback(() => {
    api.runs({ pipeline: backend, status }).then(setRuns).catch((e) => setError(e.message));
  }, [backend, status]);
  useEffect(load, [load]);

  // Which run is open: the one in the address, else the last one opened, else the latest successful run.
  const remembered = readLast();
  const openId = runId
    || (runs && runs.some((r) => r.run_id === remembered) ? remembered : null)
    || (runs && (runs.find((r) => r.status === "success") || runs[0] || {}).run_id)
    || null;
  useEffect(() => { if (openId) writeLast(openId); }, [openId]);

  const open = (id) => {
    window.location.hash = `#/results/${id}`;
    setTimeout(() => detailRef.current && detailRef.current.scrollIntoView({ behavior: "smooth", block: "start" }), 80);
  };
  const togglePick = (id) => setPicked((p) => (p.includes(id) ? p.filter((x) => x !== id) : [...p, id]));

  const columns = [
    { key: "pick", label: "", render: (r) => <input type="checkbox" aria-label={`Select run ${r.run_id} for comparison`} checked={picked.includes(r.run_id)} onChange={() => togglePick(r.run_id)} /> },
    { key: "run_id", label: "Run", num: true, render: (r) => <a href={`#/results/${r.run_id}`} onClick={(e) => { e.preventDefault(); open(r.run_id); }}>#{r.run_id}</a> },
    { key: "pipeline_name", label: "Backend", render: (r) => <span><span className="dot" style={{ "--c": BACKEND_COLOR[r.pipeline_name] }} /> {BACKEND_LABEL[r.pipeline_name]}</span> },
    { key: "status", label: "Status", render: (r) => <StatusBadge status={r.status} /> },
    { key: "batch_size", label: "Batch size", num: true, render: (r) => fmtInt(r.batch_size) },
    { key: "total_records", label: "Records", num: true, render: (r) => fmtInt(r.total_records) },
    { key: "malformed_records", label: "Malformed", num: true, render: (r) => fmtInt(r.malformed_records) },
    { key: "total_batches", label: "Batches", num: true, render: (r) => fmtInt(r.total_batches) },
    { key: "runtime_seconds", label: "Runtime", num: true, render: (r) => fmtSec(r.runtime_seconds) },
    { key: "started_at", label: "Started", render: (r) => fmtDate(r.started_at) },
    { key: "actions", label: "", render: (r) => <button className="btn small" onClick={() => open(r.run_id)}>{r.run_id === openId ? "Open now" : "Open"}</button> },
  ];

  return (
    <div className="page">
      <div className="page-head">
        <div><h1>Results and history</h1><div className="sub">Every execution is stored in MySQL automatically and is still here after a restart. Pick a run to see its results, metrics and log.</div></div>
        <div className="row">
          <select value={backend} onChange={(e) => setBackend(e.target.value)} aria-label="Filter by backend"><option value="">All backends</option>{Object.entries(BACKEND_LABEL).map(([k, v]) => <option key={k} value={k}>{v}</option>)}</select>
          <select value={status} onChange={(e) => setStatus(e.target.value)} aria-label="Filter by status"><option value="">All statuses</option><option value="success">success</option><option value="failed">failed</option><option value="cancelled">cancelled</option></select>
          <button className="btn primary" disabled={picked.length < 2} onClick={() => { window.location.hash = `#/compare?ids=${picked.join(",")}`; }}>Compare selected ({picked.length})</button>
        </div>
      </div>
      {error && <div className="notice bad" style={{ marginBottom: 12 }}>{error}</div>}

      {!runs ? <div className="empty">Loading runs...</div> : (
        <div className="card card-pad" style={{ marginBottom: 28 }}>
          <DataTable columns={columns} rows={runs} pageSize={10} filename="run_history.csv"
            rowClassName={(r) => (r.run_id === openId ? "selected-row" : "")}
            emptyText="No runs stored yet. Start one from the Run page." />
        </div>
      )}

      <div ref={detailRef}>
        {openId ? (
          <>
            <div className="page-head"><div><h1 style={{ fontSize: 22 }}>Run #{openId}{runs && runs.find((r) => r.run_id === openId) ? ` - ${BACKEND_LABEL[runs.find((r) => r.run_id === openId).pipeline_name]}` : ""}</h1><div className="sub">All values below are read from MySQL.</div></div></div>
            <ResultsView key={openId} runId={openId} />
          </>
        ) : runs && runs.length > 0 ? <div className="empty">Choose a run above.</div> : null}
      </div>
    </div>
  );
}
