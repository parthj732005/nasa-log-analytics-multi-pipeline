import { useEffect, useState } from "react";
import { api, fmtDate, fmtInt, fmtSec } from "../api.js";
import { BackendCard } from "../BackendCard.jsx";
import { BACKEND_COLOR, BACKEND_LABEL, StatCard, StatusBadge } from "../components.jsx";

export default function Home() {
  const [backends, setBackends] = useState(null);
  const [summary, setSummary] = useState(null);
  const [error, setError] = useState("");

  useEffect(() => {
    api.backends().then(setBackends).catch((e) => setError(e.message));
    api.summary().then(setSummary).catch((e) => setError(e.message));
  }, []);

  return (
    <div className="page">
      <div className="card hero">
        <h1>NASA Web Server Log Analytics</h1>
        <p>Unified Multi-Pipeline ETL and Reporting Platform</p>
        <p style={{ fontSize: 14 }}>One tool, four execution backends, one MySQL result store. Select a backend, run the complete ETL and the three analytical queries, and revisit every run later.</p>
      </div>

      {error && <div className="notice bad" style={{ marginBottom: 16 }}>{error}</div>}

      <div className="page-head"><div><h1 style={{ fontSize: 20 }}>Execution backends</h1><div className="sub">Exactly one backend is selected for each run. MongoDB is the Phase 1 foundation; all four follow the same processing specification.</div></div></div>
      <div className="grid cols-4" style={{ marginBottom: 28 }}>
        {(backends || []).map((b) => <BackendCard key={b.name} backend={b} actionLabel="Select / Interact" href={`#/run?backend=${b.name}`} />)}
        {!backends && !error && <div className="empty">Checking the backends...</div>}
      </div>

      {summary && (
        <>
          <div className="grid cols-4" style={{ marginBottom: 24 }}>
            <StatCard label="Total runs" value={fmtInt(summary.total_runs)} sub={`${fmtInt(summary.successful_runs)} successful, ${fmtInt(summary.failed_runs)} failed`} />
            <StatCard label="Stored runs" value={fmtInt(summary.total_runs)} sub={<a href="#/results">Results and history</a>} />
            <StatCard label="Last executed backend" value={summary.last_run ? BACKEND_LABEL[summary.last_run.pipeline_name] : "-"} sub={summary.last_run ? `run #${summary.last_run.run_id}, ${fmtDate(summary.last_run.started_at)}` : "no runs yet"} />
            <StatCard label="Runs per backend" value={<span style={{ fontSize: 14, fontWeight: 600, display: "flex", gap: 12, flexWrap: "wrap" }}>{Object.entries(summary.per_backend).map(([k, v]) => <span key={k}><span className="dot" style={{ "--c": BACKEND_COLOR[k] }} /> {BACKEND_LABEL[k]} {v}</span>)}{!Object.keys(summary.per_backend).length && "-"}</span>} />
          </div>
          <div className="card card-pad">
            <div className="row"><h2 style={{ margin: 0 }}>Recent executions</h2><span className="spacer" /><a href="#/results">Results and history</a></div>
            <div className="table-wrap" style={{ marginTop: 12 }}>
              <table>
                <thead><tr><th>Run</th><th>Backend</th><th>Status</th><th className="num">Records</th><th className="num">Batch size</th><th className="num">Runtime</th><th>Started</th></tr></thead>
                <tbody>
                  {summary.recent_runs.length === 0 && <tr><td colSpan={7} className="empty">No runs yet. Select a backend to start one.</td></tr>}
                  {summary.recent_runs.map((r) => (
                    <tr key={r.run_id}>
                      <td><a href={`#/results/${r.run_id}`}>#{r.run_id}</a></td>
                      <td><span className="dot" style={{ "--c": BACKEND_COLOR[r.pipeline_name] }} /> {BACKEND_LABEL[r.pipeline_name]}</td>
                      <td><StatusBadge status={r.status} /></td>
                      <td className="num">{fmtInt(r.total_records)}</td>
                      <td className="num">{fmtInt(r.batch_size)}</td>
                      <td className="num">{fmtSec(r.runtime_seconds)}</td>
                      <td>{fmtDate(r.started_at)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        </>
      )}
    </div>
  );
}
