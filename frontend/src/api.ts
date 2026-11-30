// Client cho SmartFlow API (src/smartflow/api/app.py). Kiểu dữ liệu khớp response của backend.

export type Level = "LOW" | "MEDIUM" | "HIGH";

export interface RunRow {
  run_id: string;
  scenario_id: string;
  controller: string;
  seed: number;
  mode: string | null;
  started_at: string | null;
  finished_at: string | null;
  status: string | null;
  has_metrics: boolean;
  valid: boolean | null;
  process?: string;
}

export interface ScenarioInfo {
  scenario: string;
  scenario_id: string;
  network: string;
  duration_s: number;
  vms: string[];
  incidents: string[];
}

export interface VmsSign {
  vms_id: string;
  edge: string;
  downstream: string[];
}

export interface RunDetail {
  run_id: string;
  scenario_id?: string;
  controller?: string;
  status?: string;
  process?: string;
  rtf?: number;
  config?: { network: string; vms: VmsSign[]; duration_s: number; start_clock: string };
  metrics: Record<string, number>;
}

export interface Prediction {
  intersection_id: string;
  horizon_s: number;
  queue_pred: number;
  congestion_level: Level;
  model_version: string;
  sim_time: number;
}

export interface IntersectionState {
  id: string;
  queue: number;
  vehicle_count: number;
  mean_speed: number;
  waiting_time_s: number;
  throughput: number;
  capacity: number;
  level: Level;
  approaches: Record<string, { queue: number; vehicle_count: number }>;
  prediction: Prediction | null;
}

export interface VmsEvent {
  vms_id: string;
  kind: "activate" | "deactivate";
  edge_id: string;
  trigger_source: string;
  intersections: string[];
  rerouted: number;
  declined: number;
  guard_rejected: number;
  sim_time: number;
}

export interface VehicleSample {
  id: string;
  lon: number;
  lat: number;
  angle: number;
  speed: number;
  type: string;
  edge: string;
}

export interface Snapshot {
  run_id: string;
  waiting?: boolean;
  process?: string;
  scenario_id?: string;
  sim_time: number;
  event_time: string | null;
  produced_at: string | null;
  server_time: string;
  latency_s: number | null;
  controller: string;
  pending_tls: string[];
  paused: boolean;
  vms_p: number | null;
  active_incidents: string[];
  recent_commands: { sim_time: number; command: string; status: string; error?: string }[];
  tls: Record<string, { state: string; controller: string }>;
  intersections: IntersectionState[];
  edges: { id: string; speed_ratio: number; vehicle_count: number }[];
  kpis: {
    total_queue: number;
    vehicles_on_approaches: number;
    mean_speed_ratio: number | null;
    high_intersections: number;
  };
  vms_events: VmsEvent[];
  signal_events: { tls_id: string; kind: string; reason: string; sim_time: number }[];
  vehicles?: VehicleSample[];
  vehicle_total?: number;
}

export interface AggRow {
  intersection_id: string;
  window_start: string;
  queue_avg: number;
  vehicle_count_avg: number;
  speed_avg: number;
  throughput_sum: number;
  congestion_level: Level;
}

export interface CompareRow {
  run_id: string;
  scenario_id: string | null;
  controller: string | null;
  seed: number | null;
  metrics: Record<string, number>;
}

export type NetworkGeo = GeoJSON.FeatureCollection & {
  synthetic?: boolean;
  tls_links?: Record<string, (string | null)[]>;
};

export type ControlCommand =
  | { command: "pause" }
  | { command: "resume" }
  | { command: "set_controller"; controller: string }
  | { command: "trigger_incident"; lane: string; duration_s: number }
  | { command: "set_vms_p"; vms_p: number };

export const CONTROLLERS = ["fixed", "webster", "actuated", "maxpressure"] as const;

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(path, {
    ...init,
    headers: { "Content-Type": "application/json", ...(init?.headers ?? {}) },
  });
  if (!res.ok) {
    let detail = res.statusText;
    try {
      const body = await res.json();
      detail = typeof body.detail === "string" ? body.detail : JSON.stringify(body.detail);
    } catch {
      /* body không phải JSON */
    }
    throw new Error(`${res.status}: ${detail}`);
  }
  return (await res.json()) as T;
}

export const api = {
  scenarios: () => request<ScenarioInfo[]>("/scenarios"),
  network: (name: string) => request<NetworkGeo>(`/network?network=${encodeURIComponent(name)}`),
  runs: () => request<RunRow[]>("/runs"),
  run: (id: string) => request<RunDetail>(`/runs/${encodeURIComponent(id)}`),
  startRun: (body: {
    scenario: string;
    controller: string;
    seed: number;
    rtf: number;
    duration_s?: number;
    vms_p?: number;
  }) => request<{ run_id: string; network: string }>("/runs", { method: "POST", body: JSON.stringify(body) }),
  control: (id: string, cmd: ControlCommand) =>
    request<unknown>(`/runs/${encodeURIComponent(id)}/control`, { method: "POST", body: JSON.stringify(cmd) }),
  metrics: (id: string, windowS = 60) =>
    request<{ series: AggRow[]; run_metrics: Record<string, number> }>(
      `/runs/${encodeURIComponent(id)}/metrics?window_s=${windowS}`,
    ),
  predictions: (id: string) => request<Prediction[]>(`/runs/${encodeURIComponent(id)}/predictions`),
  vms: (id: string) => request<VmsEvent[]>(`/runs/${encodeURIComponent(id)}/vms`),
  compare: (ids: string[]) => request<CompareRow[]>(`/compare?run_ids=${ids.map(encodeURIComponent).join(",")}`),
};

export function wsUrl(runId: string): string {
  const proto = window.location.protocol === "https:" ? "wss" : "ws";
  return `${proto}://${window.location.host}/ws/runs/${encodeURIComponent(runId)}`;
}

export const LEVEL_COLOR: Record<Level, [number, number, number]> = {
  LOW: [34, 197, 94],
  MEDIUM: [245, 158, 11],
  HIGH: [239, 68, 68],
};

export function fmtSimTime(s: number): string {
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  const sec = Math.floor(s % 60);
  return `${String(h).padStart(2, "0")}:${String(m).padStart(2, "0")}:${String(sec).padStart(2, "0")}`;
}
