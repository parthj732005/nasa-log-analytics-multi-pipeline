import { useEffect, useMemo, useState } from "react";
import { Bar, BarChart, CartesianGrid, Legend, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { api, fmtDate, fmtInt, fmtSec } from "./api.js";
import { BACKEND_LABEL, DataTable, QUERY_TABS, StatCard, StatusBadge, Terminal } from "./components.jsx";

const axis = { stroke: "var(--muted)", fontSize: 12 };
const tip = { contentStyle: { background: "var(--surface)", border: "1px solid var(--border)", borderRadius: 8, color: "var(--text)" } };

const COLUMNS = {
  q1: [
    { key: "log_date", label: "Log date" },
    { key: "status_code", label: "Status", num: true },
    { key: "request_count", label: "Requests", num: true, render: (r) => fmtInt(r.request_count) },
    { key: "total_bytes", label: "Total bytes", num: true, render: (r) => fmtInt(r.total_bytes) },
  ],
  q2: [
    { key: "rank_no", label: "Rank", num: true },
    { key: "resource_path", label: "Resource path", wrap: true },
    { key: "request_count", label: "Requests", num: true, render: (r) => fmtInt(r.request_count) },
    { key: "total_bytes", label: "Total bytes", num: true, render: (r) => fmtInt(r.total_bytes) },
    { key: "distinct_host_count", label: "Distinct hosts", num: true, render: (r) => fmtInt(r.distinct_host_count) },
  ],
  q3: [
    { key: "log_date", label: "Log date" },
    { key: "log_hour", label: "Hour", num: true },
    { key: "error_request_count", label: "Error requests", num: true, render: (r) => fmtInt(r.error_request_count) },
    { key: "total_request_count", label: "Total requests", num: true, render: (r) => fmtInt(r.total_request_count) },
    { key: "error_rate", label: "Error rate", num: true, render: (r) => r.error_rate.toFixed(6) },
    { key: "distinct_error_hosts", label: "Distinct error hosts", num: true, render: (r) => fmtInt(r.distinct_error_hosts) },
  ],
};

function Q1Chart({ rows }) {
  const data = useMemo(() => {
    const byDate = {};
    for (const r of rows) byDate[r.log_date] = (byDate[r.log_date] || 0) + r.request_count;
    return Object.entries(byDate).map(([date, requests]) => ({ date: date.slice(5), requests }));
  }, [rows]);
  return (
    <div className="chart-box" role="img" aria-label="Requests per day">
      <ResponsiveContainer>
        <BarChart data={data}><CartesianGrid stroke="var(--border)" strokeDasharray="3 3" /><XAxis dataKey="date" {...axis} interval="preserveStartEnd" /><YAxis {...axis} /><Tooltip {...tip} /><Bar dataKey="requests" name="Requests" fill="var(--brand)" isAnimationActive={false} /></BarChart>
      </ResponsiveContainer>
    </div>
  );
}

function Q2Chart({ rows }) {
  const data = rows.map((r) => ({ name: r.resource_path.length > 34 ? "..." + r.resource_path.slice(-31) : r.resource_path, requests: r.request_count }));
  return (
    <div className="chart-box" style={{ height: 460 }} role="img" aria-label="Top 20 resources by requests">
      <ResponsiveContainer>
        <BarChart data={data} layout="vertical" margin={{ left: 40 }}><CartesianGrid stroke="var(--border)" strokeDasharray="3 3" /><XAxis type="number" {...axis} /><YAxis type="category" dataKey="name" width={230} {...axis} /><Tooltip {...tip} /><Bar dataKey="requests" name="Requests" fill="var(--accent)" isAnimationActive={false} /></BarChart>
      </ResponsiveContainer>
    </div>
  );
}

function Q3Chart({ rows }) {
  const data = rows.map((r) => ({ label: `${r.log_date.slice(5)} ${String(r.log_hour).padStart(2, "0")}h`, rate: Number((r.error_rate * 100).toFixed(3)) }));
  return (
    <div className="chart-box" role="img" aria-label="Error rate per hour">
      <ResponsiveContainer>
        <LineChart data={data}><CartesianGrid stroke="var(--border)" strokeDasharray="3 3" /><XAxis dataKey="label" {...axis} interval={Math.max(0, Math.floor(data.length / 12))} /><YAxis {...axis} unit="%" /><Tooltip {...tip} /><Line type="monotone" dataKey="rate" name="Error rate (%)" stroke="var(--accent)" dot={false} strokeWidth={2} isAnimationActive={false} /></LineChart>
      </ResponsiveContainer>
    </div>
  );
}

/** Results of one stored run, read back from MySQL: three query tabs, metrics, logs and verification. */
export function ResultsView({ runId, tabs = ["q1", "q2", "q3", "metrics", "logs"] }) {
  const [tab, setTab] = useState(tabs[0]);
  const [run, setRun] = useState(null);
  const [data, setData] = useState({});
  const [logs, setLogs] = useState(null);
  const [error, setError] = useState("");
  const [verify, setVerify] = useState(null);
  const [verifying, setVerifying] = useState(false);
  const [acceptance, setAcceptance] = useState(null);

  useEffect(() => {
    let cancelled = false;
    setRun(null); setData({}); setLogs(null); setVerify(null); setAcceptance(null); setError("");
    api.run(runId).then((r) => !cancelled && setRun(r)).catch((e) => !cancelled && setError(e.message));
    return () => { cancelled = true; };
  }, [runId]);

  useEffect(() => {
    if (!run || run.status !== "success") return;
    for (const q of ["q1", "q2", "q3"]) {
      if (!data[q]) api.results(runId, q).then((rows) => setData((d) => ({ ...d, [q]: rows }))).catch((e) => setError(e.message));
    }
  }, [run]); // eslint-disable-line react-hooks/exhaustive-deps

  useEffect(() => {
    if (tab === "logs" && logs === null) api.logs(runId).then(setLogs).catch((e) => setError(e.message));
  }, [tab, logs, runId]);

  if (error) return <div className="notice bad">{error}</div>;
  if (!run) return <div className="empty">Loading run {runId}...</div>;

  const doVerify = async () => {
    setVerifying(true);
    try { setVerify(await api.verify(runId)); setAcceptance(await api.acceptance(runId)); } catch (e) { setVerify({ passed: false, output: e.message }); }
    setVerifying(false);
  };
  const titles = { ...Object.fromEntries(QUERY_TABS.map((t) => [t.id, t.title])), metrics: "Metrics and batches", logs: "Execution log" };

  return (
    <div>
      <div className="grid cols-4" style={{ marginBottom: 16 }}>
        <StatCard label="Run" value={`#${run.run_id}`} sub={<><StatusBadge status={run.status} /> {BACKEND_LABEL[run.pipeline_name]}</>} />
        <StatCard label="Records" value={fmtInt(run.total_records)} sub={`${fmtInt(run.malformed_records)} malformed`} />
        <StatCard label="Batches" value={fmtInt(run.total_batches)} sub={`B = ${fmtInt(run.batch_size)}, avg ${Number(run.avg_batch_size).toFixed(1)}`} />
        <StatCard label="Runtime" value={fmtSec(run.runtime_seconds)} sub={fmtDate(run.started_at)} />
      </div>
      <div className="tabs" role="tablist">
        {tabs.map((t) => <button key={t} role="tab" aria-selected={tab === t} className={`tab ${tab === t ? "active" : ""}`} onClick={() => setTab(t)}>{titles[t]}</button>)}
      </div>

      {["q1", "q2", "q3"].includes(tab) && (
        run.status !== "success" ? <div className="notice bad">This run {run.status}; no result rows were stored.</div> :
        !data[tab] ? <div className="empty">Loading results from MySQL...</div> : (
          <div className="grid" style={{ gap: 18 }}>
            <div className="notice">
              <strong>{titles[tab]}.</strong> {QUERY_TABS.find((t) => t.id === tab).desc} Showing all {data[tab].length.toLocaleString()} result rows
              of run #{runId} ({BACKEND_LABEL[run.pipeline_name]}), read from MySQL.
            </div>
            <div className="card card-pad">
              <h2>{titles[tab]} <span className="muted" style={{ fontWeight: 400 }}>- chart</span></h2>
              {tab === "q1" && <Q1Chart rows={data.q1} />}
              {tab === "q2" && <Q2Chart rows={data.q2} />}
              {tab === "q3" && <Q3Chart rows={data.q3} />}
            </div>
            <div className="card card-pad">
              <h2>{titles[tab]} <span className="muted" style={{ fontWeight: 400 }}>- table (from MySQL)</span></h2>
              <DataTable key={tab} columns={COLUMNS[tab]} rows={data[tab]} filename={`run${runId}_${tab}.csv`} pageSize={tab === "q2" ? 25 : 10} />
            </div>
          </div>
        )
      )}

      {tab === "metrics" && (
        <div className="grid cols-2">
          <div className="card card-pad">
            <h2>Stage runtimes</h2>
            <DataTable pageSize={10} filename={`run${runId}_stages.csv`} rows={run.stages} columns={[
              { key: "stage_name", label: "Stage" },
              { key: "runtime_seconds", label: "Seconds", num: true, render: (r) => Number(r.runtime_seconds).toFixed(3) },
              { key: "output_rows", label: "Output rows", num: true, render: (r) => fmtInt(r.output_rows) }]} />
            <div className="row" style={{ marginTop: 16 }}>
              <button className="btn" onClick={doVerify} disabled={verifying || run.status !== "success"}>{verifying ? "Verifying..." : "Verify against reference oracle"}</button>
            </div>
            {verify && <div className={`notice ${verify.passed ? "ok" : "bad"}`} style={{ marginTop: 12 }}><pre className="mono" style={{ margin: 0, whiteSpace: "pre-wrap" }}>{verify.output}</pre></div>}
            {acceptance && (
              <div style={{ marginTop: 12 }}>
                <h2>Full-dataset acceptance values</h2>
                <p className="muted" style={{ marginTop: 0 }}>These apply when the run used the official Jul95 + Aug95 logs.</p>
                <DataTable pageSize={10} rows={acceptance.full_dataset_checks.map((c) => ({ ...c, actual: JSON.stringify(c.actual), expected: JSON.stringify(c.expected), ok: c.ok ? "match" : "differs" }))}
                  columns={[{ key: "check", label: "Check" }, { key: "actual", label: "Actual", wrap: true }, { key: "expected", label: "Expected", wrap: true }, { key: "ok", label: "Result" }]} filename={`run${runId}_acceptance.csv`} />
              </div>
            )}
          </div>
          <div className="card card-pad">
            <h2>Per-batch statistics</h2>
            <DataTable pageSize={10} filename={`run${runId}_batches.csv`} rows={run.batches} columns={[
              { key: "batch_id", label: "Batch", num: true },
              { key: "record_count", label: "Records", num: true, render: (r) => fmtInt(r.record_count) },
              { key: "malformed_count", label: "Malformed", num: true, render: (r) => fmtInt(r.malformed_count) }]} />
          </div>
        </div>
      )}

      {tab === "logs" && (
        logs === null ? <div className="empty">Loading log...</div> :
        logs.length === 0 ? <div className="notice">No log was stored for this run (it was created before logs were saved).</div> :
        <Terminal title={`Stored log - run ${runId}`} filename={`run${runId}.log`} lines={logs.map((l) => ({ ts: l.logged_at, level: l.level, message: l.message }))} />
      )}
    </div>
  );
}
