import type { EChartsOption } from "echarts";
import { useEffect, useMemo, useState } from "react";
import { api, type CompareRow, type RunRow } from "../api";
import { Chart } from "../components/Chart";

const METRICS: { key: string; label: string; better: "lower" | "higher" }[] = [
  { key: "mean_waiting_time_s", label: "Mean waiting time (s)", better: "lower" },
  { key: "mean_time_loss_s", label: "Mean time loss (s)", better: "lower" },
  { key: "mean_travel_time_s", label: "Mean travel time (s)", better: "lower" },
  { key: "throughput", label: "Throughput (trips)", better: "higher" },
  { key: "mean_depart_delay_s", label: "Mean depart delay (s)", better: "lower" },
  { key: "teleports", label: "Teleports", better: "lower" },
  { key: "mean_queue_veh", label: "Mean queue (veh)", better: "lower" },
  { key: "vms_rerouted", label: "VMS rerouted", better: "higher" },
];

/** Đọc run_metrics (Phase 1/3, nạp bằng `smartflow db import-runs`) qua /runs + /compare. */
export function Comparison() {
  const [runs, setRuns] = useState<RunRow[]>([]);
  const [scenario, setScenario] = useState<string>("");
  const [picked, setPicked] = useState<Set<string>>(new Set());
  const [rows, setRows] = useState<CompareRow[]>([]);
  const [metric, setMetric] = useState(METRICS[0].key);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    api
      .runs()
      .then((r) => setRuns(r.filter((x) => x.has_metrics)))
      .catch((e) => setError(String(e)));
  }, []);

  const scenarios = useMemo<string[]>(() => [...new Set(runs.map((r) => r.scenario_id))].sort(), [runs]);
  const visible = runs.filter((r) => !scenario || r.scenario_id === scenario);

  useEffect(() => {
    if (picked.size === 0) {
      setRows([]);
      return;
    }
    api.compare([...picked]).then(setRows).catch((e) => setError(String(e)));
  }, [picked]);

  const toggle = (id: string) =>
    setPicked((s) => {
      const n = new Set(s);
      if (n.has(id)) n.delete(id);
      else n.add(id);
      return n;
    });

  // Nhóm theo controller (nhãn eval sweep dùng controller@p=… nằm trong run_id → hiển thị theo run).
  const option = useMemo<EChartsOption>(() => {
    const groups = new Map<string, number[]>();
    for (const r of rows) {
      const v = r.metrics[metric];
      if (v === undefined) continue;
      const g = `${r.scenario_id}/${r.controller}`;
      groups.set(g, [...(groups.get(g) ?? []), v]);
    }
    const names = [...groups.keys()];
    const means = names.map((n) => {
      const vs = groups.get(n)!;
      return Number((vs.reduce((a, b) => a + b, 0) / vs.length).toFixed(2));
    });
    return {
      tooltip: { trigger: "axis" },
      grid: { left: 60, right: 15, top: 30, bottom: 60 },
      xAxis: { type: "category", data: names, axisLabel: { rotate: 20 } },
      yAxis: { type: "value", name: METRICS.find((m) => m.key === metric)?.label },
      series: [
        { name: "mean over selected runs", type: "bar", data: means, label: { show: true, position: "top" } },
        {
          name: "runs",
          type: "scatter",
          data: names.flatMap((n, i) => groups.get(n)!.map((v) => [i, v])),
          symbolSize: 7,
        },
      ],
    };
  }, [rows, metric]);

  const selectScenario = (s: string) => {
    setScenario(s);
    setPicked(new Set(runs.filter((r) => r.scenario_id === s && r.mode === "eval").map((r) => r.run_id)));
  };

  return (
    <div className="page grid2">
      <div className="panel">
        <h3>Runs with metrics ({runs.length})</h3>
        <div className="row">
          <select value={scenario} onChange={(e) => selectScenario(e.target.value)}>
            <option value="">all scenarios</option>
            {scenarios.map((s) => (
              <option key={s}>{s}</option>
            ))}
          </select>
          <button onClick={() => setPicked(new Set())}>Clear</button>
        </div>
        {error && <div className="error">{error}</div>}
        <div className="scroll">
          <table>
            <thead>
              <tr>
                <th />
                <th>Run</th>
                <th>Controller</th>
                <th>Seed</th>
                <th>Mode</th>
                <th>Valid</th>
              </tr>
            </thead>
            <tbody>
              {visible.map((r) => (
                <tr key={r.run_id}>
                  <td>
                    <input type="checkbox" checked={picked.has(r.run_id)} onChange={() => toggle(r.run_id)} />
                  </td>
                  <td className="mono">{r.run_id}</td>
                  <td>{r.controller}</td>
                  <td>{r.seed}</td>
                  <td>{r.mode}</td>
                  <td>{r.valid === null ? "—" : r.valid ? "yes" : "NO"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>
      <div className="panel">
        <h3>Compare ({rows.length} runs)</h3>
        <select value={metric} onChange={(e) => setMetric(e.target.value)}>
          {METRICS.map((m) => (
            <option key={m.key} value={m.key}>
              {m.label} — {m.better} is better
            </option>
          ))}
        </select>
        <Chart option={option} height={320} />
        <div className="scroll">
          <table>
            <thead>
              <tr>
                <th>Run</th>
                {METRICS.map((m) => (
                  <th key={m.key}>{m.label}</th>
                ))}
              </tr>
            </thead>
            <tbody>
              {rows.map((r) => (
                <tr key={r.run_id}>
                  <td className="mono">{r.run_id}</td>
                  {METRICS.map((m) => (
                    <td key={m.key}>{r.metrics[m.key] !== undefined ? Number(r.metrics[m.key].toFixed(2)) : "—"}</td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <div className="muted">
          Báo cáo thống kê đầy đủ (95% CI, paired diff, Wilcoxon) nằm trong reports/&lt;ts&gt;/summary.md của lệnh eval.
        </div>
      </div>
    </div>
  );
}
