import { MapboxOverlay } from "@deck.gl/mapbox";
import { PathLayer, ScatterplotLayer, TextLayer } from "@deck.gl/layers";
import maplibregl from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
import { useEffect, useMemo, useRef } from "react";
import { LEVEL_COLOR, type Snapshot, type VmsSign } from "../api";

// Basemap OSM raster (ADR-010). Lớp background tối hiển thị khi tile không tải được (offline).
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
    { id: "bg", type: "background", paint: { "background-color": "#0b1220" } },
    { id: "osm", type: "raster", source: "osm", paint: { "raster-opacity": 0.35, "raster-saturation": -0.7 } },
  ],
};

interface EdgeFeature {
  id: string;
  path: [number, number][];
}
interface NodeFeature {
  id: string;
  tls: string;
  position: [number, number];
}

/** Dịch polyline sang phải theo hướng đi `meters` (tách 2 chiều của cùng con đường). */
function offsetPath(path: [number, number][], meters: number): [number, number][] {
  if (path.length < 2) return path;
  const lat0 = (path[0][1] * Math.PI) / 180;
  const mx = 111320 * Math.cos(lat0);
  const my = 110540;
  return path.map((p, i) => {
    const a = path[Math.max(0, i - 1)];
    const b = path[Math.min(path.length - 1, i + 1)];
    const dx = (b[0] - a[0]) * mx;
    const dy = (b[1] - a[1]) * my;
    const len = Math.hypot(dx, dy) || 1;
    return [p[0] + ((dy / len) * meters) / mx, p[1] + ((-dx / len) * meters) / my];
  });
}

function speedColor(ratio: number | undefined): [number, number, number, number] {
  if (ratio === undefined) return [100, 116, 139, 160];
  if (ratio >= 0.7) return [34, 197, 94, 230];
  if (ratio >= 0.4) return [245, 158, 11, 230];
  return [239, 68, 68, 240];
}

export function MapView({
  network,
  snapshot,
  vms,
  selected,
  onSelect,
}: {
  network: GeoJSON.FeatureCollection | null;
  snapshot: Snapshot | null;
  vms: VmsSign[];
  selected: string | null;
  onSelect: (tls: string) => void;
}) {
  const container = useRef<HTMLDivElement>(null);
  const map = useRef<maplibregl.Map | null>(null);
  const overlay = useRef<MapboxOverlay | null>(null);

  const { edges, nodes } = useMemo(() => {
    const edges: EdgeFeature[] = [];
    const nodes: NodeFeature[] = [];
    for (const f of network?.features ?? []) {
      const p = f.properties ?? {};
      if (p.kind === "edge" && f.geometry.type === "LineString") {
        edges.push({ id: p.id, path: offsetPath(f.geometry.coordinates as [number, number][], 3) });
      } else if (p.kind === "intersection" && f.geometry.type === "Point" && p.tls_id) {
        nodes.push({ id: p.id, tls: p.tls_id, position: f.geometry.coordinates as [number, number] });
      }
    }
    return { edges, nodes };
  }, [network]);

  useEffect(() => {
    if (!container.current) return;
    const m = new maplibregl.Map({ container: container.current, style: STYLE, center: [105.85, 21.03], zoom: 15 });
    m.addControl(new maplibregl.NavigationControl({ visualizePitch: false }), "top-right");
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

  // Fit bounds khi đổi network.
  useEffect(() => {
    if (!map.current || edges.length === 0) return;
    const b = new maplibregl.LngLatBounds();
    for (const e of edges) for (const p of e.path) b.extend(p);
    map.current.fitBounds(b, { padding: 40, duration: 0 });
  }, [edges]);

  // Mạng tổng hợp (grid3x3, projection giả quanh Hà Nội): tắt tile OSM vì đường không khớp thực tế.
  const synthetic = Boolean((network as { synthetic?: boolean } | null)?.synthetic);
  useEffect(() => {
    const m = map.current;
    if (!m) return;
    const apply = () => m.setLayoutProperty("osm", "visibility", synthetic ? "none" : "visible");
    if (m.isStyleLoaded()) apply();
    else m.once("load", apply);
  }, [synthetic]);

  useEffect(() => {
    if (!overlay.current) return;
    const speed = new Map(snapshot?.edges.map((e) => [e.id, e.speed_ratio]) ?? []);
    const inter = new Map(snapshot?.intersections.map((i) => [i.id, i]) ?? []);
    const incidentEdges = new Set((snapshot?.active_incidents ?? []).map((l) => l.replace(/_\d+$/, "")));
    const vmsState = new Map<string, string>();
    for (const ev of [...(snapshot?.vms_events ?? [])].reverse()) vmsState.set(ev.vms_id, ev.kind);
    const edgeById = new Map(edges.map((e) => [e.id, e]));
    const vmsPoints = vms
      .map((v) => {
        const e = edgeById.get(v.edge);
        return e ? { ...v, position: e.path[Math.floor(e.path.length / 2)], active: vmsState.get(v.vms_id) === "activate" } : null;
      })
      .filter((v): v is VmsSign & { position: [number, number]; active: boolean } => v !== null);

    overlay.current.setProps({
      layers: [
        new PathLayer<EdgeFeature>({
          id: "incidents",
          data: edges.filter((e) => incidentEdges.has(e.id)),
          getPath: (d) => d.path,
          getColor: [239, 68, 68, 120],
          getWidth: 14,
          widthUnits: "pixels",
          updateTriggers: { data: [...incidentEdges].join(",") },
        }),
        new PathLayer<EdgeFeature>({
          id: "edges",
          data: edges,
          getPath: (d) => d.path,
          getColor: (d) => speedColor(speed.get(d.id)),
          getWidth: 4,
          widthUnits: "pixels",
          capRounded: true,
          updateTriggers: { getColor: snapshot?.sim_time },
        }),
        new ScatterplotLayer<NodeFeature>({
          id: "prediction-ring",
          data: nodes.filter((n) => inter.get(n.tls)?.prediction),
          getPosition: (d) => d.position,
          getRadius: 30,
          radiusUnits: "meters",
          stroked: true,
          filled: false,
          lineWidthMinPixels: 3,
          getLineColor: (d) => [...LEVEL_COLOR[inter.get(d.tls)!.prediction!.congestion_level], 220],
          updateTriggers: { getLineColor: snapshot?.sim_time },
        }),
        new ScatterplotLayer<NodeFeature>({
          id: "intersections",
          data: nodes,
          pickable: true,
          getPosition: (d) => d.position,
          getRadius: (d) => 10 + Math.min(14, (inter.get(d.tls)?.queue ?? 0) / 4),
          radiusUnits: "meters",
          stroked: true,
          lineWidthMinPixels: 2,
          getLineColor: (d) => (d.tls === selected ? [255, 255, 255, 255] : [15, 23, 42, 255]),
          getFillColor: (d) => {
            const i = inter.get(d.tls);
            return i ? [...LEVEL_COLOR[i.level], 235] : [148, 163, 184, 200];
          },
          onClick: (info) => info.object && onSelect(info.object.tls),
          updateTriggers: { getFillColor: snapshot?.sim_time, getRadius: snapshot?.sim_time, getLineColor: selected },
        }),
        new ScatterplotLayer({
          id: "vms",
          data: vmsPoints,
          getPosition: (d) => d.position,
          getRadius: 9,
          radiusUnits: "meters",
          getFillColor: (d) => (d.active ? [168, 85, 247, 255] : [71, 85, 105, 220]),
          stroked: true,
          getLineColor: [255, 255, 255, 200],
          lineWidthMinPixels: 1,
          updateTriggers: { getFillColor: snapshot?.sim_time },
        }),
        new TextLayer({
          id: "labels",
          data: [
            ...nodes.map((n) => ({ position: n.position, text: n.tls })),
            ...vmsPoints.map((v) => ({ position: v.position, text: v.vms_id })),
          ],
          getPosition: (d) => d.position,
          getText: (d) => d.text,
          getSize: 12,
          getColor: [226, 232, 240, 255],
          getPixelOffset: [0, -18],
          fontWeight: 600,
          outlineWidth: 2,
          outlineColor: [15, 23, 42, 255],
          fontSettings: { sdf: true },
        }),
      ],
    });
  }, [edges, nodes, snapshot, vms, selected, onSelect]);

  return (
    <>
      <div ref={container} className="map" />
      {synthetic && (
        <div className="map-note" data-testid="synthetic-note">
          Mạng tổng hợp (grid 3×3, netgenerate) — tọa độ minh họa, không khớp đường thật; basemap tắt.
        </div>
      )}
    </>
  );
}
