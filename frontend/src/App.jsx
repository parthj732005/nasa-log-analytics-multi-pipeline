import { useEffect, useState } from "react";
import Compare from "./pages/Compare.jsx";
import Home from "./pages/Home.jsx";
import Results from "./pages/Results.jsx";
import Run from "./pages/Run.jsx";

function parseHash() {
  const raw = window.location.hash.replace(/^#/, "") || "/";
  const [path, query = ""] = raw.split("?");
  const params = Object.fromEntries(new URLSearchParams(query));
  return { parts: path.split("/").filter(Boolean), params };
}

const NAV = [["", "Home"], ["run", "Run"], ["results", "Results and history"], ["compare", "Compare"]];

function readTheme() {
  try { return localStorage.getItem("theme") || ""; } catch { return ""; }
}

export default function App() {
  const [route, setRoute] = useState(parseHash());
  const [theme, setTheme] = useState(readTheme());

  useEffect(() => {
    const onChange = () => setRoute(parseHash());
    window.addEventListener("hashchange", onChange);
    return () => window.removeEventListener("hashchange", onChange);
  }, []);
  useEffect(() => {
    if (theme) document.documentElement.setAttribute("data-theme", theme);
    else document.documentElement.removeAttribute("data-theme");
    try { localStorage.setItem("theme", theme); } catch { /* storage may be unavailable */ }
  }, [theme]);

  // Old links (#/history, #/saved) open the combined results and history page.
  const section = ["history", "saved"].includes(route.parts[0]) ? "results" : route.parts[0] || "";
  const dark = theme ? theme === "dark" : window.matchMedia("(prefers-color-scheme: dark)").matches;
  let page;
  if (section === "run") page = <Run params={route.params} />;
  else if (section === "results") page = <Results runId={["history", "saved"].includes(route.parts[0]) ? null : route.parts[1] ? Number(route.parts[1]) : null} />;
  else if (section === "compare") page = <Compare params={route.params} />;
  else page = <Home />;

  return (
    <>
      <header className="topbar">
        <a className="brand" href="#/">
          <svg className="brand-mark" viewBox="0 0 32 32" aria-hidden="true"><circle cx="16" cy="16" r="14" fill="var(--brand)" /><path d="M6 20c6-10 14-12 20-8" stroke="var(--accent)" strokeWidth="3" fill="none" /></svg>
          <span>NASA Log Analytics</span>
        </a>
        <nav className="nav" aria-label="Main">
          {NAV.map(([key, label]) => <a key={key} href={`#/${key}`} className={section === key ? "active" : ""}>{label}</a>)}
        </nav>
        <button className="btn small" onClick={() => setTheme(dark ? "light" : "dark")} aria-label="Toggle light and dark theme">{dark ? "Light mode" : "Dark mode"}</button>
      </header>
      <main>{page}</main>
    </>
  );
}
