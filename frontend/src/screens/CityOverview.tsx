import type { RunDetail, Snapshot } from "../api";
import { MapView } from "../components/MapView";
import { LiveControls, RunStatus, StartRunForm } from "../components/RunControls";

export function CityOverview({
  runId,
  run,
  network,
  snapshot,
  connected,
  latency,
  selected,
  onSelect,
  onStarted,
}: {
  runId: string | null;
  run: RunDetail | null;
  network: GeoJSON.FeatureCollection | null;
  snapshot: Snapshot | null;
  connected: boolean;
  latency: number | null;
  selected: string | null;
  onSelect: (tls: string) => void;
  onStarted: (runId: string) => void;
}) {
  const k = snapshot && !snapshot.waiting ? snapshot.kpis : null;
  return (
    <div className="overview">
      <div className="map-wrap">
        <MapView
          network={network}
          snapshot={snapshot && !snapshot.waiting ? snapshot : null}
          vms={run?.config?.vms ?? []}
          selected={selected}
          onSelect={onSelect}
        />
        {k && (
          <div className="kpi-bar">
            <div>
              <b>{k.total_queue}</b>
              <span>queue (veh)</span>
            </div>
            <div>
              <b>{k.vehicles_on_approaches}</b>
              <span>veh on approaches</span>
            </div>
            <div>
              <b>{k.mean_speed_ratio !== null ? `${Math.round(k.mean_speed_ratio * 100)}%` : "—"}</b>
              <span>speed / limit</span>
            </div>
            <div>
              <b className={k.high_intersections ? "bad" : ""}>{k.high_intersections}</b>
              <span>HIGH intersections</span>
            </div>
          </div>
        )}
        <div className="legend">
          <span className="dot" style={{ background: "#22c55e" }} /> LOW / fast
          <span className="dot" style={{ background: "#f59e0b" }} /> MEDIUM
          <span className="dot" style={{ background: "#ef4444" }} /> HIGH / slow
          <span className="dot ring" /> predicted (+H)
          <span className="dot" style={{ background: "#a855f7" }} /> VMS active
        </div>
      </div>
      <aside className="sidebar">
        <StartRunForm onStarted={onStarted} />
        {runId && (
          <>
            <RunStatus snapshot={snapshot} connected={connected} latency={latency} />
            <LiveControls runId={runId} snapshot={snapshot} hasVms={(run?.config?.vms ?? []).length > 0} />
          </>
        )}
      </aside>
    </div>
  );
}
