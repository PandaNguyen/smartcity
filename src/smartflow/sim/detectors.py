"""Generate `detectors.add.xml` for every TLS-controlled junction (§4.2).

- E2 trên mọi incoming lane, dài `min(lane_length, 100 m)`, kết thúc tại stop line.
- E1 tại stop line mỗi incoming lane (throughput).
- E1 tại đầu mỗi outgoing lane.
"""

import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

E2_MAX_LENGTH_M = 100.0
STOPLINE_OFFSET_M = 0.5
OUTGOING_POS_M = 5.0
DETECTOR_PERIOD_S = "3600"
DETECTOR_FILE = "/dev/null"  # giá trị đọc qua TraCI, không cần file output (ADR-005)


def e2_id(lane: str) -> str:
    return f"e2_{lane}"


def e1_in_id(lane: str) -> str:
    return f"e1in_{lane}"


def e1_out_id(lane: str) -> str:
    return f"e1out_{lane}"


def controlled_lanes(net: Any) -> tuple[list[Any], list[Any]]:
    """Incoming and outgoing lanes (sumolib Lane objects) of all TLS links, de-duplicated, sorted."""
    incoming: dict[str, Any] = {}
    outgoing: dict[str, Any] = {}
    for tls in net.getTrafficLights():
        for in_lane, out_lane, _ in tls.getConnections():
            incoming[in_lane.getID()] = in_lane
            outgoing[out_lane.getID()] = out_lane
    return (
        [incoming[k] for k in sorted(incoming)],
        [outgoing[k] for k in sorted(outgoing)],
    )


def write_detectors(net: Any, path: Path) -> int:
    incoming, outgoing = controlled_lanes(net)
    root = ET.Element("additional")
    for lane in incoming:
        lane_id, length = lane.getID(), lane.getLength()
        e2_len = min(length, E2_MAX_LENGTH_M)
        ET.SubElement(
            root,
            "laneAreaDetector",
            id=e2_id(lane_id),
            lane=lane_id,
            pos=f"{length - e2_len:.2f}",
            endPos=f"{length:.2f}",
            freq=DETECTOR_PERIOD_S,
            file=DETECTOR_FILE,
        )
        ET.SubElement(
            root,
            "inductionLoop",
            id=e1_in_id(lane_id),
            lane=lane_id,
            pos=f"{max(length - STOPLINE_OFFSET_M, 0.0):.2f}",
            period=DETECTOR_PERIOD_S,
            file=DETECTOR_FILE,
        )
    for lane in outgoing:
        lane_id = lane.getID()
        ET.SubElement(
            root,
            "inductionLoop",
            id=e1_out_id(lane_id),
            lane=lane_id,
            pos=f"{min(OUTGOING_POS_M, lane.getLength() / 2):.2f}",
            period=DETECTOR_PERIOD_S,
            file=DETECTOR_FILE,
        )
    ET.indent(root)
    ET.ElementTree(root).write(path, encoding="UTF-8", xml_declaration=True)
    return len(root)
