import { BACKEND_COLOR, BackendIcon } from "./components.jsx";

/** One of the four backend cards: name, description, technology icon, live availability and an action. */
export function BackendCard({ backend, selected = false, actionLabel = "Select", onAction, href }) {
  const b = backend;
  const action = href ? (
    <a className={`btn ${selected ? "primary" : ""}`} href={href} style={{ textAlign: "center" }}>{actionLabel}</a>
  ) : (
    <button className={`btn ${selected ? "primary" : ""}`} onClick={onAction}>{selected ? "Selected" : actionLabel}</button>
  );
  return (
    <div className={`card backend-card ${selected ? "selected" : ""}`} style={{ "--c": BACKEND_COLOR[b.name] }}>
      <div className="backend-head">
        <div className="backend-icon"><BackendIcon name={b.name} /></div>
        <div>
          <h3>{b.label}</h3>
          <div className="phase">{b.phase}</div>
        </div>
        <span className="spacer" />
        <span className={`badge ${b.available ? "ok" : "bad"}`}>{b.available ? "Available" : "Unavailable"}</span>
      </div>
      <p>{b.description}</p>
      <div className="avail-detail">{b.detail}</div>
      {action}
    </div>
  );
}
