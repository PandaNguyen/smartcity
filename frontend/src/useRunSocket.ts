import { useEffect, useRef, useState } from "react";
import { type Snapshot, wsUrl } from "./api";

export interface HistoryPoint {
  sim_time: number;
  queue: Record<string, number>;
  predicted: Record<string, number>; // queue dự báo tại sim_time + horizon
  horizon: number;
}

export interface SocketState {
  snapshot: Snapshot | null;
  connected: boolean;
  /** Độ trễ wall-clock: lúc trình duyệt nhận − produced_at của obs mới nhất (giây). */
  displayLatencyS: number | null;
  history: HistoryPoint[];
}

const MAX_HISTORY = 900;

/** WebSocket `/ws/runs/{id}` (1 Hz), tự kết nối lại; giữ lịch sử queue phía client cho biểu đồ live. */
export function useRunSocket(runId: string | null): SocketState {
  const [state, setState] = useState<SocketState>({
    snapshot: null,
    connected: false,
    displayLatencyS: null,
    history: [],
  });
  const historyRef = useRef<HistoryPoint[]>([]);

  useEffect(() => {
    historyRef.current = [];
    setState({ snapshot: null, connected: false, displayLatencyS: null, history: [] });
    if (!runId) return;
    let ws: WebSocket | null = null;
    let closed = false;
    let retry: number | undefined;

    const connect = () => {
      ws = new WebSocket(wsUrl(runId));
      ws.onopen = () => setState((s) => ({ ...s, connected: true }));
      ws.onclose = () => {
        setState((s) => ({ ...s, connected: false }));
        if (!closed) retry = window.setTimeout(connect, 2000);
      };
      ws.onmessage = (ev) => {
        const snap = JSON.parse(ev.data) as Snapshot;
        const latency = snap.produced_at ? (Date.now() - Date.parse(snap.produced_at)) / 1000 : null;
        if (!snap.waiting && snap.intersections) {
          const h = historyRef.current;
          if (h.length === 0 || h[h.length - 1].sim_time < snap.sim_time) {
            const queue: Record<string, number> = {};
            const predicted: Record<string, number> = {};
            let horizon = 0;
            for (const i of snap.intersections) {
              queue[i.id] = i.queue;
              if (i.prediction) {
                predicted[i.id] = i.prediction.queue_pred;
                horizon = i.prediction.horizon_s;
              }
            }
            h.push({ sim_time: snap.sim_time, queue, predicted, horizon });
            if (h.length > MAX_HISTORY) h.splice(0, h.length - MAX_HISTORY);
          }
        }
        setState({ snapshot: snap, connected: true, displayLatencyS: latency, history: [...historyRef.current] });
      };
    };
    connect();
    return () => {
      closed = true;
      if (retry) window.clearTimeout(retry);
      ws?.close();
    };
  }, [runId]);

  return state;
}
