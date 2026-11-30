import { useEffect, useMemo, useState } from "react";
import { Bar, BarChart, CartesianGrid, Cell, Legend, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { api, fmtDate, fmtInt, fmtSec } from "../api.js";
import { BACKEND_COLOR, BACKEND_LABEL, DataTable, StatusBadge } from "../components.jsx";

const STAGES = ["load", "parse", "q1_daily_traffic", "q2_top_resources", "q3_hourly_errors", "result_load"];
const STAGE_COLORS = ["#2563eb", "#7c3aed", "#10b981", "#f59e0b", "#ef4444", "#64748b"];
const axis = { stroke: "var(--muted)", fontSize: 12 };
const tip = { contentStyle: { background: "var(--surface)", border: "1px solid var(--border)", borderRadius: 8, color: "var(--text)" } };

function Picker({ onCompare }) {
  const [runs, setRuns] = useState(null);
  const [picked, setPicked] = useState([]);
  useEffect(() => { api.runs({ status: "success" }).then(setRuns); }, []);
  const toggle = (id) => setPicked((p) => (p.includes(id) ? p.filter((x) => x !== id) : [...p, id]));
  if (!runs) return <div className="empty">Loading runs...</div>;
  const columns = [
    { key: "pick", label: "", render: (r) => <input type="checkbox" aria-label={`Select run ${r.run_id}`} checked={picked.includes(r.run_id)} onChange={() => toggle(r.run_id)} /> },
    { key: "run_id", label: "Run", num: true },
    { key: "pipeline_name", label: "Backend", render: (r) => <span><span className="dot" style={{ "--c": BACKEND_COLOR[r.pipeline_name] }} /> {BACKEND_LABEL[r.pipeline_name]}</span> },
    { key: "batch_size", label: "Batch size", num: true, render: (r) => fmtInt(r.batch_size) },
    { key: "total_records", label: "Records", num: true, render: (r) => fmtInt(r.total_records) },
    { key: "runtime_seconds", label: "Runtime", num: true, render: (r) => fmtSec(r.runtime_seconds) },
    { key: "started_at", label: "Started", render: (r) => fmtDate(r.started_at) },
  ];
  return (
    <div className="card card-pad">
      <p className="muted" style={{ marginTop: 0 }}>Select at least two successful runs. For a fair comparison choose runs with the same dataset size and batch size; select several runs of one backend to see its runtime variability.</p>
      <DataTable columns={columns} rows={runs} pageSize={25} filename="runs.csv" toolbar={<button className="btn primary small" disabled={picked.length < 2} onClick={() => onCompare(picked)}>Compare {picked.length} runs</button>} />
    </div>
  );
}

function stats(values) {
  const n = values.length;
  const mean = values.reduce((a, b) => a + b, 0) / n;
  const sd = n > 1 ? Math.sqrt(values.reduce((a, b) => a + (b - mean) ** 2, 0) / (n - 1)) : 0;
  return { n, mean, min: Math.min(...values), max: Math.max(...values), sd };
}

export default function Compare({ params }) {
  const ids = useMemo(() => (params.ids ? params.ids.split(",").map(Number).filter(Boolean) : []), [params.ids]);
  const [data, setData] = useState(null);
  const [error, setError] = useState("");

  useEffect(() => {
    setData(null); setError("");
    if (ids.length >= 2) api.compare(ids).then(setData).catch((e) => setError(e.message));
  }, [ids]);

  const go = (picked) => { window.location.hash = `#/compare?ids=${picked.join(",")}`; };
  const runs = data ? data.runs : [];
  const label = (r) => `#${r.run_id} ${BACKEND_LABEL[r.pipeline_name]}`;
  const runtimeData = runs.map((r) => ({ name: label(r), seconds: Number(r.runtime_seconds.toFixed(3)), backend: r.pipeline_name }));
  const stageData = runs.map((r) => ({ name: label(r), ...Object.fromEntries(STAGES.map((s) => [s, r.stages[s] ? Number(r.stages[s].toFixed(3)) : 0])) }));
  const byBackend = {};
  for (const r of runs) if (r.status === "success") (byBackend[r.pipeline_name] ||= []).push(r.runtime_seconds);
  const repeated = Object.entries(byBackend).filter(([, v]) => v.length > 1).map(([k, v]) => ({ backend: BACKEND_LABEL[k], ...stats(v) }));
  const eqBadge = (r, q) => {
    const eq = r.equivalent_to_first;
    if (!eq) return <span className="badge plain">n/a</span>;
    return <span className={`badge ${eq[q] ? "ok" : "bad"}`}>{eq[q] ? "identical" : "different"}</span>;
  };

  return (
    <div className="page">
      <div className="page-head"><div><h1>Run comparison</h1><div className="sub">Compare runtime, totals and result equivalence across backends. Results are compared with the first run, error rates within 1e-9.</div></div>{ids.length >= 2 && <a className="btn" href="#/compare">Choose other runs</a>}</div>
      {error && <div className="notice bad">{error}</div>}
      {ids.length < 2 && <Picker onCompare={go} />}
      {ids.length >= 2 && !data && !error && <div className="empty">Comparing runs...</div>}
      {data && (
        <div className="grid" style={{ gap: 18 }}>
          <div className={`notice ${data.same_dataset_and_batch_size ? "ok" : ""}`}>
            {data.same_dataset_and_batch_size ? "These runs use the same dataset size and batch size, so their runtimes are comparable." : "These runs differ in dataset size or batch size - their runtimes are not directly comparable."}
          </div>
          <div className="card card-pad">
            <h2>Summary</h2>
            <div className="table-wrap"><table>
              <thead><tr><th>Run</th><th>Status</th><th className="num">Batch size</th><th className="num">Records</th><th className="num">Malformed</th><th className="num">Batches</th><th className="num">Avg batch</th><th className="num">Runtime</th><th>Q1</th><th>Q2</th><th>Q3</th></tr></thead>
              <tbody>{runs.map((r) => (
                <tr key={r.run_id}>
                  <td><a href={`#/results/${r.run_id}`}>{label(r)}</a></td><td><StatusBadge status={r.status} /></td>
                  <td className="num">{fmtInt(r.batch_size)}</td><td className="num">{fmtInt(r.total_records)}</td><td className="num">{fmtInt(r.malformed_records)}</td>
                  <td className="num">{fmtInt(r.total_batches)}</td><td className="num">{Number(r.avg_batch_size).toFixed(1)}</td><td className="num">{fmtSec(r.runtime_seconds)}</td>
                  <td>{eqBadge(r, "q1_daily_traffic")}</td><td>{eqBadge(r, "q2_top_resources")}</td><td>{eqBadge(r, "q3_hourly_errors")}</td>
                </tr>))}</tbody>
            </table></div>
          </div>
          <div className="grid cols-2">
            <div className="card card-pad"><h2>Overall runtime (seconds)</h2>
              <div className="chart-box" role="img" aria-label="Overall runtime per run"><ResponsiveContainer><BarChart data={runtimeData}><CartesianGrid stroke="var(--border)" strokeDasharray="3 3" /><XAxis dataKey="name" {...axis} interval={0} /><YAxis {...axis} /><Tooltip {...tip} /><Bar dataKey="seconds" name="Runtime (s)" isAnimationActive={false}>{runtimeData.map((d, i) => <Cell key={i} fill={BACKEND_COLOR[d.backend]} />)}</Bar></BarChart></ResponsiveContainer></div></div>
            <div className="card card-pad"><h2>Stage runtimes (seconds)</h2>
              <div className="chart-box" role="img" aria-label="Stage runtimes per run"><ResponsiveContainer><BarChart data={stageData}><CartesianGrid stroke="var(--border)" strokeDasharray="3 3" /><XAxis dataKey="name" {...axis} interval={0} /><YAxis {...axis} /><Tooltip {...tip} /><Legend />{STAGES.map((s, i) => <Bar key={s} dataKey={s} stackId="a" fill={STAGE_COLORS[i]} isAnimationActive={false} />)}</BarChart></ResponsiveContainer></div></div>
          </div>
          <div className="card card-pad">
            <h2>Stage-level runtime table</h2>
            <div className="table-wrap"><table>
              <thead><tr><th>Run</th>{STAGES.map((s) => <th className="num" key={s}>{s}</th>)}</tr></thead>
              <tbody>{runs.map((r) => <tr key={r.run_id}><td>{label(r)}</td>{STAGES.map((s) => <td className="num" key={s}>{r.stages[s] !== undefined ? r.stages[s].toFixed(3) : "-"}</td>)}</tr>)}</tbody>
            </table></div>
          </div>
          {repeated.length > 0 && (
            <div className="card card-pad"><h2>Repeated runs - runtime variability</h2>
              <div className="table-wrap"><table>
                <thead><tr><th>Backend</th><th className="num">Runs</th><th className="num">Mean</th><th className="num">Min</th><th className="num">Max</th><th className="num">Std dev</th></tr></thead>
                <tbody>{repeated.map((s) => <tr key={s.backend}><td>{s.backend}</td><td className="num">{s.n}</td><td className="num">{s.mean.toFixed(3)} s</td><td className="num">{s.min.toFixed(3)} s</td><td className="num">{s.max.toFixed(3)} s</td><td className="num">{s.sd.toFixed(3)} s</td></tr>)}</tbody>
              </table></div></div>
          )}
        </div>
      )}
    </div>
  );
}
