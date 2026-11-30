// Thin wrappers over the FastAPI endpoints. Errors carry the server's message.
async function request(url, options) {
  const res = await fetch(url, options);
  if (!res.ok) {
    let message = `${res.status} ${res.statusText}`;
    try {
      const body = await res.json();
      if (body.detail) message = typeof body.detail === "string" ? body.detail : JSON.stringify(body.detail);
    } catch { /* keep the status text */ }
    throw new Error(message);
  }
  const type = res.headers.get("content-type") || "";
  return type.includes("application/json") ? res.json() : res.text();
}

const post = (url, body) =>
  request(url, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body ?? {}) });

export const api = {
  backends: (refresh = false) => request(`/api/backends${refresh ? "?refresh=true" : ""}`),
  config: () => request("/api/config"),
  summary: () => request("/api/summary"),
  runs: (params = {}) => {
    const q = new URLSearchParams(Object.entries(params).filter(([, v]) => v !== undefined && v !== "" && v !== false));
    return request(`/api/runs?${q}`);
  },
  run: (id) => request(`/api/runs/${id}`),
  results: (id, query) => request(`/api/runs/${id}/results/${query}`),
  logs: (id) => request(`/api/runs/${id}/logs`),
  verify: (id) => post(`/api/runs/${id}/verify`),
  acceptance: (id) => request(`/api/runs/${id}/acceptance`),
  compare: (ids) => request(`/api/compare?ids=${ids.join(",")}`),
  start: (body) => post("/api/runs", body),
  cancel: () => post("/api/live/cancel"),
  live: () => request("/api/live"),
};

export function downloadText(filename, text, type = "text/plain") {
  const url = URL.createObjectURL(new Blob([text], { type }));
  const a = Object.assign(document.createElement("a"), { href: url, download: filename });
  document.body.appendChild(a);
  a.click();
  a.remove();
  URL.revokeObjectURL(url);
}

export function toCsv(columns, rows) {
  const esc = (v) => {
    const s = v === null || v === undefined ? "" : String(v);
    return /[",\n]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s;
  };
  return [columns.map((c) => esc(c.label)).join(","), ...rows.map((r) => columns.map((c) => esc(r[c.key])).join(","))].join("\n");
}

export const fmtInt = (n) => (n === null || n === undefined ? "-" : Number(n).toLocaleString("en-US"));
export const fmtSec = (n, d = 2) => (n === null || n === undefined ? "-" : `${Number(n).toFixed(d)} s`);
export const fmtDate = (s) => (s ? String(s).slice(0, 19) : "-");
