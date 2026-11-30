import { useEffect, useMemo, useRef, useState } from "react";
import { downloadText, toCsv } from "./api.js";

export const BACKEND_COLOR = { mongodb: "#10b981", mapreduce: "#6366f1", pig: "#ec4899", hive: "#f59e0b" };
export const BACKEND_LABEL = { mongodb: "MongoDB", mapreduce: "Hadoop MapReduce", pig: "Apache Pig", hive: "Apache Hive" };
export const QUERY_TABS = [
  { id: "q1", title: "Q1: Daily Traffic Summary",
    desc: "For each log date and status code: the number of requests and the total bytes transferred." },
  { id: "q2", title: "Q2: Top Requested Resources",
    desc: "The 20 most requested resource paths (ties by path A to Z): request count, total bytes and number of distinct hosts." },
  { id: "q3", title: "Q3: Hourly Error Analysis",
    desc: "For each log date and hour: requests with status 400 to 599, total requests, error rate (errors / total) and distinct hosts that caused errors." },
];

export function BackendIcon({ name }) {
  const common = { viewBox: "0 0 24 24", fill: "none", stroke: "currentColor", strokeWidth: 1.8, strokeLinecap: "round", strokeLinejoin: "round", "aria-hidden": true };
  if (name === "mongodb")   // leaf
    return (<svg {...common}><path d="M12 2c3.5 3.2 5.5 6.5 5.5 10.2 0 3.3-2.1 6-5.5 7.3-3.4-1.3-5.5-4-5.5-7.3C6.5 8.5 8.5 5.2 12 2z" /><path d="M12 22V10" /></svg>);
  if (name === "mapreduce")   // map -> reduce graph
    return (<svg {...common}><circle cx="5" cy="6" r="2" /><circle cx="5" cy="18" r="2" /><circle cx="12" cy="12" r="2" /><circle cx="19" cy="12" r="2" /><path d="M7 6.8l3.2 3.8M7 17.2l3.2-3.8M14 12h3" /></svg>);
  if (name === "pig")   // pig face
    return (<svg {...common}><path d="M5 8l2.5 1.6M19 8l-2.5 1.6" /><circle cx="12" cy="13" r="7" /><ellipse cx="12" cy="14.5" rx="3" ry="2.2" /><path d="M11 14.5h.01M13 14.5h.01M9 11.5h.01M15 11.5h.01" /></svg>);
  return (<svg {...common}><path d="M12 2.5l8 4.6v9.8l-8 4.6-8-4.6V7.1l8-4.6z" /><path d="M12 8l4 2.3v4.4L12 17l-4-2.3v-4.4L12 8z" /></svg>);   // hive hexagon
}

export function StatusBadge({ status }) {
  const cls = { success: "ok", failed: "bad", cancelled: "warn", running: "warn", refused: "bad" }[status] || "plain";
  return <span className={`badge ${cls}`}>{status}</span>;
}

export function StatCard({ label, value, sub }) {
  return (
    <div className="card stat">
      <div className="k">{label}</div>
      <div className="v">{value}</div>
      {sub ? <div className="s">{sub}</div> : null}
    </div>
  );
}

/** Sortable, filterable, paginated table with CSV export of the current view. */
export function DataTable({ columns, rows, pageSize = 25, filename = "export.csv", toolbar = null, emptyText = "No rows.", rowClassName = null }) {
  const [sort, setSort] = useState(null);
  const [filter, setFilter] = useState("");
  const [page, setPage] = useState(0);
  const [size, setSize] = useState(pageSize);

  const view = useMemo(() => {
    const needle = filter.trim().toLowerCase();
    let out = needle ? rows.filter((r) => columns.some((c) => String(r[c.key] ?? "").toLowerCase().includes(needle))) : rows;
    if (sort) {
      const { key, dir } = sort;
      out = [...out].sort((a, b) => {
        const x = a[key], y = b[key];
        const cmp = typeof x === "number" && typeof y === "number" ? x - y : String(x ?? "").localeCompare(String(y ?? ""));
        return dir === "asc" ? cmp : -cmp;
      });
    }
    return out;
  }, [rows, columns, filter, sort]);

  useEffect(() => setPage(0), [filter, size, rows]);
  const pages = Math.max(1, Math.ceil(view.length / size));
  const shown = view.slice(page * size, page * size + size);
  const toggle = (key) => setSort((s) => (s && s.key === key ? (s.dir === "asc" ? { key, dir: "desc" } : null) : { key, dir: "asc" }));

  return (
    <div>
      <div className="table-tools">
        <input type="text" placeholder="Filter rows..." value={filter} onChange={(e) => setFilter(e.target.value)} aria-label="Filter rows" />
        <span className="muted">{view.length.toLocaleString()} of {rows.length.toLocaleString()} rows</span>
        <span className="spacer" />
        {toolbar}
        <button className="btn small" onClick={() => downloadText(filename, toCsv(columns, view), "text/csv")} disabled={!view.length}>Export CSV</button>
      </div>
      <div className="table-wrap">
        <table>
          <thead>
            <tr>
              {columns.map((c) => (
                <th key={c.key} className={`sortable ${c.num ? "num" : ""}`} onClick={() => toggle(c.key)} aria-sort={sort && sort.key === c.key ? (sort.dir === "asc" ? "ascending" : "descending") : "none"}>
                  {c.label}{sort && sort.key === c.key ? (sort.dir === "asc" ? " ▲" : " ▼") : ""}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {shown.length === 0 ? (
              <tr><td colSpan={columns.length} className="empty">{emptyText}</td></tr>
            ) : shown.map((r, i) => (
              <tr key={i} className={rowClassName ? rowClassName(r) : ""}>
                {columns.map((c) => (
                  <td key={c.key} className={`${c.num ? "num" : ""} ${c.wrap ? "wrap" : ""}`}>{c.render ? c.render(r) : r[c.key] ?? ""}</td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <div className="pager">
        <span>Rows per page</span>
        <select value={size} onChange={(e) => setSize(Number(e.target.value))} aria-label="Rows per page">
          {[10, 25, 50, 100].map((n) => <option key={n} value={n}>{n}</option>)}
        </select>
        <button className="btn small" disabled={page === 0} onClick={() => setPage(page - 1)}>Prev</button>
        <span>Page {page + 1} / {pages}</span>
        <button className="btn small" disabled={page >= pages - 1} onClick={() => setPage(page + 1)}>Next</button>
      </div>
    </div>
  );
}

/** Terminal showing the real run log (live or stored). */
export function Terminal({ lines, title = "Live terminal", filename = "run.log", running = false }) {
  const ref = useRef(null);
  const [auto, setAuto] = useState(true);
  useEffect(() => {
    if (auto && ref.current) ref.current.scrollTop = ref.current.scrollHeight;
  }, [lines, auto]);
  const text = () => lines.map((l) => `${l.ts} [${l.level}] ${l.message}`).join("\n") + "\n";
  return (
    <div className="terminal">
      <div className="terminal-bar">
        <span className="dots"><i /><i /><i /></span>
        <span>{title}{running ? " - running" : ""}</span>
        <span className="spacer" />
        <label style={{ display: "flex", gap: 6, alignItems: "center", cursor: "pointer" }}>
          <input type="checkbox" checked={auto} onChange={(e) => setAuto(e.target.checked)} /> Auto-scroll
        </label>
        <button className="btn small" disabled={!lines.length} onClick={() => downloadText(filename, text())}>Download log</button>
      </div>
      <div className="terminal-body" ref={ref} role="log" aria-live="off">
        {lines.length === 0 ? <div className="terminal-empty">No output yet. Start a run to see the real backend log here.</div> : lines.map((l, i) => (
          <div className="ln" key={i}>
            <span className="ts">{String(l.ts).slice(11, 23)}</span>
            <span className={`lv lv-${l.level}`}>[{l.level}]</span>
            {l.message}
          </div>
        ))}
      </div>
    </div>
  );
}
