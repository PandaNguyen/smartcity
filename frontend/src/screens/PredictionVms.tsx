import type { EChartsOption } from "echarts";
import { useEffect, useMemo, useState } from "react";
import { api, fmtSimTime, type RunDetail, type Snapshot, type VmsEvent } from "../api";
import { Chart } from "../components/Chart";

export function PredictionVms({
  runId,
  run,
  snapshot,
}: {
  runId: string | null;
  run: RunDetail | null;
  snapshot: Snapshot | null;
}) {
  const [dbEvents, setDbEvents] = useState<VmsEvent[]>([]);
  const inters = snapshot?.intersections ?? [];
  const signs = run?.config?.vms ?? [];

  useEffect(() => {
    if (!runId) return;
    api.vms(runId).then(setDbEvents).catch(() => setDbEvents([]));
  }, [runId, snapshot?.vms_events.length]);

  // VMS events: live (WebSocket) mới nhất trước; nếu run đã xong thì lấy từ DB.
  const events: VmsEvent[] = snapshot?.vms_events.length ? snapshot.vms_events : [...dbEvents].reverse();
  const status = new Map<string, VmsEvent>();
  for (const ev of [...events].reverse()) status.set(ev.vms_id, ev);

  const option = useMemo<EChartsOption>(
    () => ({
      tooltip: { trigger: "axis" },
      legend: { data: ["current queue", "predicted queue (t+H)", "capacity"] },
      grid: { left: 45, right: 15, top: 35, bottom: 30 },
      xAxis: { type: "category", data: inters.map((i) => i.id) },
      yAxis: { type: "value", name: "veh" },
      series: [
        { name: "current queue", type: "bar", data: inters.map((i) => i.queue) },
        {
          name: "predicted queue (t+H)",
          type: "bar",
          data: inters.map((i) => (i.prediction ? Number(i.prediction.queue_pred.toFixed(1)) : null)),
        },
        { name: "capacity", type: "scatter", symbol: "rect", data: inters.map((i) => i.capacity) },
      ],
    }),
    [inters],
  );

  if (!runId) return <div className="page muted">Chọn hoặc start một run.</div>;
  return (
    <div className="page grid2">
      <div className="panel">
        <h3>Congestion prediction</h3>
        <Chart option={option} height={280} />
        <table>
          <thead>
            <tr>
              <th>Intersection</th>
              <th>Queue now</th>
              <th>Level now</th>
              <th>Predicted</th>
              <th>Level (pred)</th>
              <th>Model</th>
            </tr>
          </thead>
          <tbody>
            {inters.map((i) => (
              <tr key={i.id}>
                <td>{i.id}</td>
                <td>{i.queue}</td>
                <td className={`lvl ${i.level}`}>{i.level}</td>
                <td>{i.prediction ? `${i.prediction.queue_pred.toFixed(1)} @+${i.prediction.horizon_s}s` : "—"}</td>
                <td className={i.prediction ? `lvl ${i.prediction.congestion_level}` : ""}>
                  {i.prediction?.congestion_level ?? "—"}
                </td>
                <td className="muted">{i.prediction?.model_version ?? "—"}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <div className="panel">
        <h3>VMS {snapshot?.vms_p !== null && snapshot?.vms_p !== undefined ? `(compliance p = ${snapshot.vms_p})` : ""}</h3>
        {signs.length === 0 ? (
          <div className="muted">Scenario không có VMS.</div>
        ) : (
          <table>
            <thead>
              <tr>
                <th>VMS</th>
                <th>Edge</th>
                <th>Downstream</th>
                <th>State</th>
              </tr>
            </thead>
            <tbody>
              {signs.map((s) => {
                const st = status.get(s.vms_id);
                const active = st?.kind === "activate";
                return (
                  <tr key={s.vms_id}>
                    <td>{s.vms_id}</td>
                    <td>{s.edge}</td>
                    <td>{s.downstream.join(", ")}</td>
                    <td className={active ? "lvl HIGH" : "muted"}>
                      {active ? `ACTIVE (${st.trigger_source}: ${st.intersections.join(", ")})` : "off"}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        )}
        <h3>Events</h3>
        <table>
          <thead>
            <tr>
              <th>Sim time</th>
              <th>VMS</th>
              <th>Kind</th>
              <th>Trigger</th>
              <th>Rerouted</th>
              <th>Declined</th>
              <th>Guard</th>
            </tr>
          </thead>
          <tbody>
            {events.slice(0, 30).map((e, idx) => (
              <tr key={`${e.vms_id}-${e.sim_time}-${idx}`}>
                <td>{fmtSimTime(e.sim_time)}</td>
                <td>{e.vms_id}</td>
                <td>{e.kind}</td>
                <td>
                  {e.trigger_source} {e.intersections.join(",")}
                </td>
                <td>{e.rerouted}</td>
                <td>{e.declined}</td>
                <td>{e.guard_rejected}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}
