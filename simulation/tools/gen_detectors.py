"""Sinh detectors.add.xml từ .net.xml (SPEC §4.2). Dùng: python simulation/tools/gen_detectors.py <net.xml> <out.add.xml>"""

import argparse
from pathlib import Path

import sumolib

from smartflow.sim.detectors import write_detectors

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("net", type=Path)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    n = write_detectors(sumolib.net.readNet(str(args.net)), args.out)
    print(f"{n} detectors -> {args.out}")
