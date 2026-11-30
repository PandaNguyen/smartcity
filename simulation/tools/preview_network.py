"""Sinh preview.html (Leaflet + nền OSM) để đối chiếu network với bản đồ (SPEC Phase 1b AC).

Dùng: python simulation/tools/preview_network.py osm_badinh   (chạy `smartflow net geojson` trước)
"""

import argparse
import json

from smartflow.paths import networks_dir

TEMPLATE = """<!doctype html>
<html lang="vi">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Network preview: __NAME__</title>
<link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css">
<script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
<style>
  html, body, #map { height: 100%; margin: 0; }
  .legend { background: #fff; padding: 6px 10px; font: 13px sans-serif; border-radius: 4px; }
</style>
</head>
<body>
<div id="map"></div>
<script>
const data = __DATA__;
const map = L.map("map");
L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {
  maxZoom: 19, attribution: "&copy; OpenStreetMap contributors"
}).addTo(map);
const layer = L.geoJSON(data, {
  style: f => ({ color: "#d6336c", weight: 1 + f.properties.lanes, opacity: 0.8 }),
  pointToLayer: (f, latlng) => L.circleMarker(latlng, {
    radius: f.properties.kind === "intersection" ? 8 : 3,
    color: f.properties.kind === "intersection" ? "#1971c2" : "#495057",
    fillOpacity: 0.9
  }),
  onEachFeature: (f, l) => l.bindPopup(
    Object.entries(f.properties).map(([k, v]) => `<b>${k}</b>: ${v}`).join("<br>"))
}).addTo(map);
map.fitBounds(layer.getBounds());
const legend = L.control({ position: "topright" });
legend.onAdd = () => {
  const d = L.DomUtil.create("div", "legend");
  d.innerHTML = "<b>__NAME__</b><br>đỏ: edge SUMO (độ dày ~ số làn)<br>xanh lớn: nút có đèn";
  return d;
};
legend.addTo(map);
</script>
</body>
</html>
"""

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("network")
    args = parser.parse_args()
    directory = networks_dir() / args.network
    data = json.loads((directory / "network.geojson").read_text(encoding="utf-8"))
    out = directory / "preview.html"
    html = TEMPLATE.replace("__NAME__", args.network).replace(
        "__DATA__", json.dumps(data, ensure_ascii=False)
    )
    out.write_text(html, encoding="utf-8")
    print(out)
