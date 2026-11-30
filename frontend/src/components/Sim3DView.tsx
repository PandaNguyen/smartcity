import { MapboxOverlay } from "@deck.gl/mapbox";
import { ColumnLayer, PathLayer, PolygonLayer, TextLayer } from "@deck.gl/layers";
import maplibregl from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
import { useEffect, useMemo, useRef, useState } from "react";
import { type IntersectionState, LEVEL_COLOR, type Snapshot, type VehicleSample, type VmsSign } from "../api";

// Mô phỏng 3D (ADR-012): xe là khối hộp theo loại, vị trí 1 Hz nội suy tuyến tính trong trình duyệt.
const STYLE: maplibregl.StyleSpecification = {
  version: 8,
  sources: {
    osm: {
      type: "raster",
      tiles: ["https://tile.openstreetmap.org/{z}/{x}/{y}.png"],
      tileSize: 256,
      maxzoom: 19,
      attribution: "© OpenStreetMap contributors",
    },
  },
  layers: [
    { id: "bg", type: "background", paint: { "background-color": "#0a0f1c" } },
    { id: "osm", type: "raster", source: "osm", paint: { "raster-opacity": 0.45, "raster-saturation": -0.8, "raster-brightness-max": 0.55 } },
  ],
};

const LANE_W = 3.2;
type RGBA = [number, number, number, number];
const VEHICLE_SHAPE: Record<string, { len: number; wid: number; h: number; color: RGBA }> = {
  car: { len: 4.5, wid: 1.8, h: 1.5, color: [56, 189, 248, 255] },
  motorcycle: { len: 2.0, wid: 0.8, h: 1.3, color: [251, 191, 36, 255] },
  bus: { len: 12, wid: 2.5, h: 3.2, color: [52, 211, 153, 255] },
  truck: { len: 8, wid: 2.5, h: 3.0, color: [192, 132, 252, 255] },
};
const DEFAULT_SHAPE = VEHICLE_SHAPE.car;

interface Road {
  id: string;
  path: [number, number][];
  width: number;
}

function metersPerDeg(lat: number): [number, number] {
  return [111320 * Math.cos((lat * Math.PI) / 180), 110540];
}

/** Dịch polyline sang phải theo hướng đi `meters` (2 chiều đường nằm cạnh nhau, giao thông bên phải). */
function offsetPath(path: [number, number][], meters: number): [number, number][] {
  if (path.length < 2) return path;
  const [mx, my] = metersPerDeg(path[0][1]);
  return path.map((p, i) => {
    const a = path[Math.max(0, i - 1)];
    const b = path[Math.min(path.length - 1, i + 1)];
    const dx = (b[0] - a[0]) * mx;
    const dy = (b[1] - a[1]) * my;
    const len = Math.hypot(dx, dy) || 1;
    return [p[0] + ((dy / len) * meters) / mx, p[1] + ((-dx / len) * meters) / my];
  });
}

/** Footprint hộp xe: SUMO cho vị trí mũi xe + góc (0 = bắc, theo chiều kim đồng hồ). */
function footprint(v: { lon: number; lat: number; angle: number }, len: number, wid: number): [number, number][] {
  const [mx, my] = metersPerDeg(v.lat);
  const th = (v.angle * Math.PI) / 180;
  const fx = Math.sin(th);
  const fy = Math.cos(th); // hướng tiến (đông, bắc)
  const rx = fy;
  const ry = -fx; // bên phải
  const corners: [number, number][] = [
    [0, wid / 2],
    [0, -wid / 2],
    [-len, -wid / 2],
    [-len, wid / 2],
  ];
  return corners.map(([f, r]) => [v.lon + (f * fx + r * rx) / mx, v.lat + (f * fy + r * ry) / my]);
}

function lerpAngle(a: number, b: number, t: number): number {
  const d = ((b - a + 540) % 360) - 180;
  return a + d * t;
}

function speedColor(ratio: number | undefined): RGBA {
  if (ratio === undefined) return [100, 116, 139, 200];
  if (ratio >= 0.7) return [34, 197, 94, 255];
  if (ratio >= 0.4) return [245, 158, 11, 255];
  return [239, 68, 68, 255];
}

function signalColor(chars: string[]): RGBA {
  if (chars.some((c) => c === "G" || c === "g")) return [34, 197, 94, 255];
  if (chars.some((c) => c === "y" || c === "Y")) return [250, 204, 21, 255];
  return [239, 68, 68, 255];
}

interface Frame {
  at: number; // performance.now() lúc nhận
  byId: Map<string, VehicleSample>;
}

export function Sim3DView({
  network,
  snapshot,
  vms,
}: {
  network: (GeoJSON.FeatureCollection & { synthetic?: boolean; tls_links?: Record<string, (string | null)[]> }) | null;
  snapshot: Snapshot | null;
  vms: VmsSign[];
}) {
  const container = useRef<HTMLDivElement>(null);
  const map = useRef<maplibregl.Map | null>(null);
  const overlay = useRef<MapboxOverlay | null>(null);
  const prev = useRef<Frame | null>(null);
  const curr = useRef<Frame | null>(null);
  const interval = useRef(1000);
  const staticLayers = useRef<unknown[]>([]);
  const [showVehicles, setShowVehicles] = useState(true);
  const [showColumns, setShowColumns] = useState(true);
  const showVehiclesRef = useRef(showVehicles);
  showVehiclesRef.current = showVehicles;

  const { roads, tlsPos, roadById } = useMemo(() => {
    const roads: Road[] = [];
    const tlsPos = new Map<string, [number, number]>();
    for (const f of network?.features ?? []) {
      const p = f.properties ?? {};
      if (p.kind === "edge" && f.geometry.type === "LineString") {
        const width = Math.max(1, Number(p.lanes) || 1) * LANE_W;
        roads.push({ id: p.id, width, path: offsetPath(f.geometry.coordinates as [number, number][], width / 2) });
      } else if (p.kind === "intersection" && p.tls_id && f.geometry.type === "Point" && !tlsPos.has(p.tls_id)) {
        tlsPos.set(p.tls_id, f.geometry.coordinates as [number, number]);
      }
    }
    return { roads, tlsPos, roadById: new Map(roads.map((r) => [r.id, r])) };
  }, [network]);

  // Map + overlay.
  useEffect(() => {
    if (!container.current) return;
    const m = new maplibregl.Map({
      container: container.current,
      style: STYLE,
      center: [105.85, 21.03],
      zoom: 16,
      pitch: 60,
      bearing: -25,
      maxPitch: 80,
    });
    m.addControl(new maplibregl.NavigationControl({ visualizePitch: true }), "top-right");
    const ov = new MapboxOverlay({ interleaved: false, layers: [] });
    m.addControl(ov);
    map.current = m;
    overlay.current = ov;
    return () => {
      m.remove();
      map.current = null;
      overlay.current = null;
    };
  }, []);

  const synthetic = Boolean(network?.synthetic);
  useEffect(() => {
    const m = map.current;
    if (!m) return;
    const apply = () => m.setLayoutProperty("osm", "visibility", synthetic ? "none" : "visible");
    if (m.isStyleLoaded()) apply();
    else m.once("load", apply);
  }, [synthetic]);

  useEffect(() => {
    if (!map.current || roads.length === 0) return;
    const b = new maplibregl.LngLatBounds();
    for (const r of roads) for (const p of r.path) b.extend(p);
    map.current.fitBounds(b, { padding: 60, duration: 0, pitch: 60, bearing: -25 });
  }, [roads]);

  // Khung xe mới từ snapshot.
  useEffect(() => {
    if (!snapshot?.vehicles) return;
    const now = performance.now();
    const last = curr.current;
    if (last) {
      const sameFrame = last.byId.size === snapshot.vehicles.length && snapshot.vehicles.every((v) => last.byId.get(v.id)?.lon === v.lon);
      if (sameFrame) return;
      interval.current = Math.min(2000, Math.max(300, now - last.at));
    }
    prev.current = last;
    curr.current = { at: now, byId: new Map(snapshot.vehicles.map((v) => [v.id, v])) };
  }, [snapshot]);

  // Lớp tĩnh / theo snapshot (đường, đèn, cột queue, VMS, incident).
  useEffect(() => {
    const speed = new Map(snapshot?.edges.map((e) => [e.id, e.speed_ratio]) ?? []);
    const inter = new Map(snapshot?.intersections.map((i) => [i.id, i]) ?? []);
    const incidentEdges = new Set((snapshot?.active_incidents ?? []).map((l) => l.replace(/_\d+$/, "")));
    const vmsState = new Map<string, string>();
    for (const ev of [...(snapshot?.vms_events ?? [])].reverse()) vmsState.set(ev.vms_id, ev.kind);

    const lights: { position: [number, number]; color: RGBA }[] = [];
    for (const [tls, links] of Object.entries(network?.tls_links ?? {})) {
      const state = snapshot?.tls[tls]?.state;
      const byEdge = new Map<string, string[]>();
      links.forEach((edge, idx) => {
        if (!edge) return;
        byEdge.set(edge, [...(byEdge.get(edge) ?? []), state?.[idx] ?? "r"]);
      });
      for (const [edge, chars] of byEdge) {
        const road = roadById.get(edge);
        if (!road) continue;
        const end = road.path[road.path.length - 1];
        lights.push({ position: offsetPath(road.path, road.width / 2 + 1)[road.path.length - 1] ?? end, color: state ? signalColor(chars) : [100, 116, 139, 255] });
      }
    }
    const vmsPts = vms
      .map((v) => {
        const r = roadById.get(v.edge);
        if (!r) return null;
        const pos = offsetPath(r.path, r.width / 2 + 3)[Math.floor(r.path.length / 2)];
        return { ...v, position: pos, active: vmsState.get(v.vms_id) === "activate" };
      })
      .filter((v): v is VmsSign & { position: [number, number]; active: boolean } => v !== null);
    const incidents = roads
      .filter((r) => incidentEdges.has(r.id))
      .map((r) => ({ position: r.path[Math.floor(r.path.length / 2)] }));
    interface Col {
      tls: string;
      position: [number, number];
      i: IntersectionState | undefined;
    }
    const columns: Col[] = [...tlsPos.entries()].map(([tls, position]) => ({ tls, position, i: inter.get(tls) }));

    staticLayers.current = [
      new PathLayer<Road>({
        id: "asphalt",
        data: roads,
        getPath: (d) => d.path,
        getWidth: (d) => d.width,
        widthUnits: "meters",
        getColor: [42, 48, 62, 255],
        capRounded: true,
        jointRounded: true,
      }),
      new PathLayer<Road>({
        id: "speed-strip",
        data: roads,
        getPath: (d) => offsetPath(d.path, -d.width / 2 + 0.4),
        getWidth: 0.8,
        widthUnits: "meters",
        widthMinPixels: 1.5,
        getColor: (d) => speedColor(speed.get(d.id)),
        updateTriggers: { getColor: snapshot?.sim_time },
      }),
      new ColumnLayer<Col>({
        id: "queue-columns",
        data: showColumns ? columns.filter((c) => c.i) : [],
        diskResolution: 24,
        radius: 7,
        extruded: true,
        getPosition: (d) => d.position,
        getElevation: (d) => 2 + (d.i?.queue ?? 0) * 1.5,
        getFillColor: (d) => [...LEVEL_COLOR[d.i!.level], 150] as RGBA,
        updateTriggers: { getElevation: snapshot?.sim_time, getFillColor: snapshot?.sim_time },
      }),
      new ColumnLayer({
        id: "signals",
        data: lights,
        diskResolution: 12,
        radius: 1.1,
        extruded: true,
        getPosition: (d) => d.position,
        getElevation: 5,
        getFillColor: (d) => d.color,
        updateTriggers: { getFillColor: snapshot?.sim_time },
      }),
      new ColumnLayer({
        id: "vms-boards",
        data: vmsPts,
        diskResolution: 4,
        radius: 2.5,
        extruded: true,
        getPosition: (d) => d.position,
        getElevation: 7,
        getFillColor: (d) => (d.active ? [168, 85, 247, 255] : [71, 85, 105, 255]),
        updateTriggers: { getFillColor: snapshot?.sim_time },
      }),
      new ColumnLayer({
        id: "incidents",
        data: incidents,
        diskResolution: 3,
        radius: 3,
        extruded: true,
        getPosition: (d) => d.position,
        getElevation: 3,
        getFillColor: [239, 68, 68, 255],
      }),
      new TextLayer({
        id: "labels-3d",
        data: [
          ...columns.map((c) => ({
            position: c.position,
            text: c.i ? `${c.tls.slice(0, 12)}\n${c.i.queue} veh` : c.tls.slice(0, 12),
            z: 6 + (c.i?.queue ?? 0) * 1.5,
          })),
          ...vmsPts.map((v) => ({ position: v.position, text: v.active ? `${v.vms_id} ⚠ REROUTE` : v.vms_id, z: 10 })),
          ...incidents.map((i) => ({ position: i.position, text: "⚠ incident", z: 6 })),
        ],
        getPosition: (d) => [d.position[0], d.position[1], d.z],
        getText: (d) => d.text,
        getSize: 13,
        getColor: [241, 245, 249, 255],
        outlineWidth: 2,
        outlineColor: [15, 23, 42, 255],
        fontSettings: { sdf: true },
        characterSet: "auto",
        billboard: true,
      }),
    ];
  }, [roads, roadById, tlsPos, network, snapshot, vms, showColumns]);

  // Vòng animation: nội suy vị trí xe giữa 2 khung.
  useEffect(() => {
    let raf = 0;
    const tick = () => {
      const ov = overlay.current;
      const c = curr.current;
      if (ov) {
        const vehicles: { polygon: [number, number][]; h: number; color: RGBA }[] = [];
        if (c && showVehiclesRef.current) {
          const t = Math.min(1, (performance.now() - c.at) / interval.current);
          const p = prev.current;
          for (const v of c.byId.values()) {
            const o = p?.byId.get(v.id);
            const pos = o
              ? { lon: o.lon + (v.lon - o.lon) * t, lat: o.lat + (v.lat - o.lat) * t, angle: lerpAngle(o.angle, v.angle, t) }
              : v;
            const shape = VEHICLE_SHAPE[v.type] ?? DEFAULT_SHAPE;
            vehicles.push({ polygon: footprint(pos, shape.len, shape.wid), h: shape.h, color: shape.color });
          }
        }
        ov.setProps({
          layers: [
            ...(staticLayers.current as never[]),
            new PolygonLayer({
              id: "vehicles",
              data: vehicles,
              extruded: true,
              getPolygon: (d) => d.polygon,
              getElevation: (d) => d.h,
              getFillColor: (d) => d.color,
              material: { ambient: 0.5, diffuse: 0.6, shininess: 32, specularColor: [255, 255, 255] },
            }),
          ],
        });
      }
      raf = requestAnimationFrame(tick);
    };
    raf = requestAnimationFrame(tick);
    return () => cancelAnimationFrame(raf);
  }, []);

  const preset = (pitch: number, bearing: number) => map.current?.easeTo({ pitch, bearing, duration: 800 });

  return (
    <div className="map-wrap">
      <div ref={container} className="map" />
      <div className="hud">
        <div className="row">
          <button onClick={() => preset(60, -25)}>3D</button>
          <button onClick={() => preset(75, 30)}>Street</button>
          <button onClick={() => preset(0, 0)}>Top</button>
        </div>
        <label className="check">
          <input type="checkbox" checked={showVehicles} onChange={(e) => setShowVehicles(e.target.checked)} /> vehicles
        </label>
        <label className="check">
          <input type="checkbox" checked={showColumns} onChange={(e) => setShowColumns(e.target.checked)} /> queue columns
        </label>
        <div className="muted" data-testid="vehicle-count">
          {snapshot?.vehicles ? `${snapshot.vehicles.length} / ${snapshot.vehicle_total} vehicles shown` : "no vehicle data"}
        </div>
      </div>
      <div className="legend">
        <span className="dot" style={{ background: "#38bdf8" }} /> car
        <span className="dot" style={{ background: "#fbbf24" }} /> motorcycle
        <span className="dot" style={{ background: "#34d399" }} /> bus
        <span className="dot" style={{ background: "#c084fc" }} /> truck
        <span className="muted">· column = queue (color = level) · pole = signal · purple board = VMS</span>
      </div>
      {synthetic && <div className="map-note">Mạng tổng hợp (grid 3×3) — tọa độ minh họa; basemap tắt.</div>}
    </div>
  );
}
