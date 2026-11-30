import { useCallback, useEffect, useState } from "react";
import { api, type NetworkGeo, type RunDetail, type RunRow } from "./api";
import { Sim3DView } from "./components/Sim3DView";
import { CityOverview } from "./screens/CityOverview";
import { Comparison } from "./screens/Comparison";
import { IntersectionDetail } from "./screens/IntersectionDetail";
import { PredictionVms } from "./screens/PredictionVms";
import { useRunSocket } from "./useRunSocket";

const TABS = [
  "City Overview",
  "3D Simulation",
  "Intersection Detail",
  "Prediction & VMS",
  "Scenario Comparison",
] as const;
type Tab = (typeof TABS)[number];

export function App() {
  const [tab, setTab] = useState<Tab>("City Overview");
  const [runs, setRuns] = useState<RunRow[]>([]);
  const [runId, setRunId] = useState<string | null>(null);
  const [run, setRun] = useState<RunDetail | null>(null);
  const [network, setNetwork] = useState<NetworkGeo | null>(null);
  const [selected, setSelected] = useState<string | null>(null);
  const { snapshot, connected, displayLatencyS, history } = useRunSocket(runId);

  const refreshRuns = useCallback(() => {
    api.runs().then(setRuns).catch(() => undefined);
  }, []);

  useEffect(() => {
    refreshRuns();
    const t = window.setInterval(refreshRuns, 10000);
    return () => window.clearInterval(t);
  }, [refreshRuns]);

  // Chi tiết run (config: network, VMS); run vừa start có thể chưa có trong DB → thử lại.
  useEffect(() => {
    setRun(null);
    if (!runId) return;
    let alive = true;
    const load = () =>
      api
        .run(runId)
        .then((r) => {
          if (!alive) return;
          setRun(r);
          if (!r.config) window.setTimeout(load, 3000);
        })
        .catch(() => alive && window.setTimeout(load, 3000));
    load();
    return () => {
      alive = false;
    };
  }, [runId]);

  const networkName = run?.config?.network ?? "grid3x3";
  useEffect(() => {
    api.network(networkName).then(setNetwork).catch(() => setNetwork(null));
  }, [networkName]);

  // ADR-014: run "real" (smartflow ingest) hiển thị cùng run live; map lấy config.network.
  const liveRuns = runs.filter(
    (r) => r.mode === "live" || r.mode === "real" || r.process === "running",
  );

  const onStarted = (id: string) => {
    setRunId(id);
    refreshRuns();
  };
  const onSelect = useCallback((tls: string) => setSelected(tls), []);

  return (
    <div className="app">
      <header>
        <div className="brand">SmartFlow · Traffic Operation Center</div>
        <nav>
          {TABS.map((t) => (
            <button key={t} className={t === tab ? "active" : ""} onClick={() => setTab(t)}>
              {t}
            </button>
          ))}
        </nav>
        <select value={runId ?? ""} onChange={(e) => setRunId(e.target.value || null)} data-testid="run-select">
          <option value="">— select live run —</option>
          {liveRuns.map((r) => (
            <option key={r.run_id} value={r.run_id}>
              {r.run_id} {r.process ? `(${r.process})` : r.status ? `(${r.status})` : ""}
            </option>
          ))}
        </select>
        <span className={connected ? "ok" : "muted"}>{connected ? "● WS" : "○ WS"}</span>
      </header>
      <main>
        {tab === "City Overview" && (
          <CityOverview
            runId={runId}
            run={run}
            network={network}
            snapshot={snapshot}
            connected={connected}
            latency={displayLatencyS}
            selected={selected}
            onSelect={onSelect}
            onStarted={onStarted}
          />
        )}
        {tab === "3D Simulation" && (
          <div className="sim3d">
            <Sim3DView
              network={network}
              snapshot={snapshot && !snapshot.waiting ? snapshot : null}
              vms={run?.config?.vms ?? []}
            />
          </div>
        )}
        {tab === "Intersection Detail" && (
          <IntersectionDetail runId={runId} snapshot={snapshot} history={history} selected={selected} onSelect={onSelect} />
        )}
        {tab === "Prediction & VMS" && <PredictionVms runId={runId} run={run} snapshot={snapshot} />}
        {tab === "Scenario Comparison" && <Comparison />}
      </main>
    </div>
  );
}
