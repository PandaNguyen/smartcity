import { useEffect, useState } from "react";
import { api, CONTROLLERS, type ControlCommand, fmtSimTime, type ScenarioInfo, type Snapshot } from "../api";

export function StartRunForm({ onStarted }: { onStarted: (runId: string) => void }) {
  const [scenarios, setScenarios] = useState<ScenarioInfo[]>([]);
  const [scenario, setScenario] = useState("rush_hour");
  const [controller, setController] = useState("maxpressure");
  const [seed, setSeed] = useState(1);
  const [rtf, setRtf] = useState(10);
  const [duration, setDuration] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    api.scenarios().then(setScenarios).catch((e) => setError(String(e)));
  }, []);

  const submit = async () => {
    setBusy(true);
    setError(null);
    try {
      const res = await api.startRun({
        scenario,
        controller,
        seed,
        rtf,
        ...(duration ? { duration_s: Number(duration) } : {}),
      });
      onStarted(res.run_id);
    } catch (e) {
      setError(String(e));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="panel">
      <h3>Start live run</h3>
      <label>
        Scenario
        <select value={scenario} onChange={(e) => setScenario(e.target.value)}>
          {scenarios.map((s) => (
            <option key={s.scenario} value={s.scenario}>
              {s.scenario} ({s.network}
              {s.vms.length ? `, ${s.vms.length} VMS` : ""})
            </option>
          ))}
        </select>
      </label>
      <label>
        Controller
        <select value={controller} onChange={(e) => setController(e.target.value)}>
          {CONTROLLERS.map((c) => (
            <option key={c}>{c}</option>
          ))}
        </select>
      </label>
      <div className="row">
        <label>
          Seed
          <input type="number" min={0} value={seed} onChange={(e) => setSeed(Number(e.target.value))} />
        </label>
        <label>
          RTF
          <input type="number" min={1} max={20} value={rtf} onChange={(e) => setRtf(Number(e.target.value))} />
        </label>
        <label>
          Duration (s)
          <input
            placeholder="scenario"
            title="phải lớn hơn warm-up của scenario (900 s)"
            value={duration}
            onChange={(e) => setDuration(e.target.value)}
          />
        </label>
      </div>
      <button disabled={busy} onClick={submit} data-testid="start-run">
        {busy ? "Starting…" : "Start"}
      </button>
      {error && <div className="error">{error}</div>}
    </div>
  );
}

export function LiveControls({
  runId,
  snapshot,
  hasVms,
}: {
  runId: string;
  snapshot: Snapshot | null;
  hasVms: boolean;
}) {
  const [controller, setController] = useState("webster");
  const [lane, setLane] = useState("B1C1_0");
  const [duration, setDuration] = useState(600);
  const [p, setP] = useState(0.4);
  const [msg, setMsg] = useState<string | null>(null);

  const send = async (cmd: ControlCommand) => {
    try {
      await api.control(runId, cmd);
      setMsg(`sent ${cmd.command}`);
    } catch (e) {
      setMsg(String(e));
    }
  };
  const running = snapshot?.process === "running";

  return (
    <div className="panel">
      <h3>Operator</h3>
      <div className="row">
        <button disabled={!running || snapshot?.paused} onClick={() => send({ command: "pause" })}>
          Pause
        </button>
        <button disabled={!running || !snapshot?.paused} onClick={() => send({ command: "resume" })}>
          Resume
        </button>
      </div>
      <div className="row">
        <select value={controller} onChange={(e) => setController(e.target.value)}>
          {CONTROLLERS.map((c) => (
            <option key={c}>{c}</option>
          ))}
        </select>
        <button disabled={!running} onClick={() => send({ command: "set_controller", controller })} data-testid="set-controller">
          Set controller
        </button>
      </div>
      <div className="row">
        <input value={lane} onChange={(e) => setLane(e.target.value)} style={{ width: 90 }} />
        <input type="number" value={duration} min={10} onChange={(e) => setDuration(Number(e.target.value))} style={{ width: 70 }} />
        <button
          disabled={!running}
          onClick={() => send({ command: "trigger_incident", lane, duration_s: duration })}
          data-testid="trigger-incident"
        >
          Incident
        </button>
      </div>
      {hasVms && (
        <div className="row">
          <input type="range" min={0} max={1} step={0.1} value={p} onChange={(e) => setP(Number(e.target.value))} />
          <span>{p.toFixed(1)}</span>
          <button disabled={!running} onClick={() => send({ command: "set_vms_p", vms_p: p })}>
            Set VMS p
          </button>
        </div>
      )}
      {msg && <div className="muted">{msg}</div>}
    </div>
  );
}

export function RunStatus({
  snapshot,
  connected,
  latency,
}: {
  snapshot: Snapshot | null;
  connected: boolean;
  latency: number | null;
}) {
  if (!snapshot || snapshot.waiting) {
    return (
      <div className="panel">
        <h3>Status</h3>
        <div className="muted">
          {connected ? "Waiting for telemetry…" : "Not connected"} {snapshot?.process && `(process: ${snapshot.process})`}
        </div>
      </div>
    );
  }
  const clock = snapshot.event_time
    ? new Date(snapshot.event_time).toLocaleTimeString("vi-VN", { timeZone: "Asia/Ho_Chi_Minh" })
    : "—";
  return (
    <div className="panel">
      <h3>Status</h3>
      <dl className="kv">
        <dt>Sim time</dt>
        <dd>
          {fmtSimTime(snapshot.sim_time)} ({clock})
        </dd>
        <dt>Controller</dt>
        <dd>
          {snapshot.controller}
          {snapshot.pending_tls.length > 0 && <span className="warn"> · switching {snapshot.pending_tls.length} TLS</span>}
        </dd>
        <dt>State</dt>
        <dd>{snapshot.paused ? "PAUSED" : (snapshot.process ?? "live")}</dd>
        <dt>Update delay</dt>
        <dd className={latency !== null && latency > 2 ? "warn" : ""} data-testid="latency">
          {latency !== null ? `${latency.toFixed(2)} s` : "—"}
        </dd>
        <dt>Incidents</dt>
        <dd>{snapshot.active_incidents.join(", ") || "—"}</dd>
        {snapshot.vms_p !== null && (
          <>
            <dt>VMS p</dt>
            <dd>{snapshot.vms_p}</dd>
          </>
        )}
      </dl>
      {snapshot.recent_commands.length > 0 && (
        <div className="cmds">
          {[...snapshot.recent_commands].reverse().map((c, i) => (
            <div key={i} className={c.status === "rejected" ? "error" : "muted"}>
              {fmtSimTime(c.sim_time)} {c.command}: {c.status}
              {c.error ? ` — ${c.error}` : ""}
            </div>
          ))}
        </div>
      )}
    </div>
  );
}
