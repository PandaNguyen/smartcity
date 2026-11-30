import type { EChartsOption } from "echarts";
import { useEffect, useMemo, useState } from "react";
import { type AggRow, api, fmtSimTime, type Snapshot } from "../api";
import { Chart } from "../components/Chart";
import type { HistoryPoint } from "../useRunSocket";

const SIGNAL_COLOR: Record<string, string> = {
  G: "#22c55e",
  g: "#86efac",
  y: "#f59e0b",
  Y: "#f59e0b",
  r: "#ef4444",
  R: "#ef4444",
};

export function IntersectionDetail({
  runId,
  snapshot,
  history,
  selected,
  onSelect,
}: {
  runId: string | null;
  snapshot: Snapshot | null;
  history: HistoryPoint[];
  selected: string | null;
  onSelect: (tls: string) => void;
}) {
  const [series, setSeries] = useState<AggRow[]>([]);
  const inters = snapshot?.intersections ?? [];
  const current = inters.find((i) => i.id === selected) ?? null;
  const tls = selected ? snapshot?.tls[selected] : undefined;

  useEffect(() => {
    if (!runId) return;
    let alive = true;
    const load = () =>
      api
        .metrics(runId, 60)
        .then((r) => alive && setSeries(r.series))
        .catch(() => undefined);
    load();
    const t = window.setInterval(load, 10000);
    return () => {
      alive = false;
      window.clearInterval(t);
    };
  }, [runId]);

  const liveOption = useMemo<EChartsOption>(() => {
    if (!selected) return {};
    const actual = history.map((h) => [h.sim_time, h.queue[selected] ?? null]);
    const pred = history
      .filter((h) => h.predicted[selected] !== undefined)
      .map((h) => [h.sim_time + h.horizon, h.predicted[selected]]);
    return {
      tooltip: { trigger: "axis" },
      legend: { data: ["queue (live)", "predicted queue at t+H"] },
      grid: { left: 45, right: 15, top: 35, bottom: 30 },
      xAxis: { type: "value", name: "sim s", axisLabel: { formatter: (v: number) => fmtSimTime(v) } },
      yAxis: { type: "value", name: "veh" },
      series: [
        { name: "queue (live)", type: "line", showSymbol: false, data: actual },
        { name: "predicted queue at t+H", type: "line", showSymbol: false, lineStyle: { type: "dashed" }, data: pred },
      ],
    };
  }, [history, selected]);

  const aggOption = useMemo<EChartsOption>(() => {
    const rows = series.filter((r) => r.intersection_id === selected);
    return {
      tooltip: { trigger: "axis" },
      legend: { data: ["queue_avg", "speed_avg (m/s)", "throughput / 60 s"] },
      grid: { left: 45, right: 45, top: 35, bottom: 30 },
      xAxis: { type: "time" },
      yAxis: [
        { type: "value", name: "veh" },
        { type: "value", name: "m/s", splitLine: { show: false } },
      ],
      series: [
        { name: "queue_avg", type: "line", showSymbol: false, data: rows.map((r) => [r.window_start, r.queue_avg]) },
        {
          name: "speed_avg (m/s)",
          type: "line",
          yAxisIndex: 1,
          showSymbol: false,
          data: rows.map((r) => [r.window_start, r.speed_avg]),
        },
        { name: "throughput / 60 s", type: "bar", data: rows.map((r) => [r.window_start, r.throughput_sum]) },
      ],
    };
  }, [series, selected]);

  return (
    <div className="page">
      <div className="toolbar">
        <label>
          Intersection
          <select value={selected ?? ""} onChange={(e) => onSelect(e.target.value)}>
            <option value="" disabled>
              choose…
            </option>
            {inters.map((i) => (
              <option key={i.id} value={i.id}>
                {i.id}
              </option>
            ))}
          </select>
        </label>
      </div>
      {!current ? (
        <div className="muted">Chọn intersection (hoặc click trên bản đồ) khi có run live.</div>
      ) : (
        <div className="grid2">
          <div className="panel">
            <h3>
              {current.id} — <span className={`lvl ${current.level}`}>{current.level}</span>
            </h3>
            {tls && (
              <>
                <div className="muted">controller: {tls.controller}</div>
                <div className="signal">
                  {tls.state.split("").map((c, idx) => (
                    <span key={idx} title={`link ${idx}: ${c}`} style={{ background: SIGNAL_COLOR[c] ?? "#64748b" }} />
                  ))}
                </div>
              </>
            )}
            <dl className="kv">
              <dt>Queue</dt>
              <dd>
                {current.queue} / {current.capacity} veh
              </dd>
              <dt>Vehicles</dt>
              <dd>{current.vehicle_count}</dd>
              <dt>Mean speed</dt>
              <dd>{current.mean_speed.toFixed(1)} m/s</dd>
              <dt>Waiting</dt>
              <dd>{current.waiting_time_s.toFixed(0)} s</dd>
              <dt>Prediction</dt>
              <dd>
                {current.prediction
                  ? `${current.prediction.queue_pred.toFixed(1)} veh (${current.prediction.congestion_level}) @ +${current.prediction.horizon_s} s`
                  : "—"}
              </dd>
            </dl>
            <table>
              <thead>
                <tr>
                  <th>Approach</th>
                  <th>Queue</th>
                  <th>Vehicles</th>
                </tr>
              </thead>
              <tbody>
                {Object.entries(current.approaches).map(([name, a]) => (
                  <tr key={name}>
                    <td>{name}</td>
                    <td>{a.queue}</td>
                    <td>{a.vehicle_count}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <div className="panel">
            <h3>Live queue (WebSocket)</h3>
            <Chart option={liveOption} />
            <h3>Aggregates 60 s (TimescaleDB)</h3>
            <Chart option={aggOption} />
          </div>
        </div>
      )}
    </div>
  );
}
